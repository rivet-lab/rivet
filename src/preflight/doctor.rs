use crate::access::RunSessions;
use crate::config::{Config, DestinationType};
pub(super) use crate::destination::trim_probe_error;
use crate::error::Result;
use crate::error::codes;
use crate::plan::cursor_admission::admit_exports;
use crate::preflight::cdc_health;
use crate::source::preflight::{DoctorCheck, HarmNote};
use anyhow::OrCode as _;

#[derive(Debug, serde::Serialize)]
struct DoctorReport {
    config_path: String,
    all_ok: bool,
    checks: Vec<DoctorCheck>,
}

fn print_doctor_json(config_path: &str, all_ok: bool, checks: &[DoctorCheck]) {
    let report = DoctorReport {
        config_path: config_path.to_string(),
        all_ok,
        checks: checks.to_vec(),
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&report).unwrap_or_else(|_| "{}".into())
    );
}

/// Record a check and, in text mode, render its `[OK]/[FAIL]` line **from the same struct**.
fn emit_check(checks: &mut Vec<DoctorCheck>, json: bool, mut check: DoctorCheck) {
    check.detail = check.detail.map(|d| crate::redact::redact_secrets(&d));
    if !json {
        let name = crate::redact::one_line(&check.name);
        if check.ok {
            match &check.detail {
                Some(d) => println!("[OK]  {} — {}", name, d),
                None => println!("[OK]  {}", name),
            }
        } else {
            println!("[FAIL] {}: {}", name, check.detail.as_deref().unwrap_or(""));
            if let Some(h) = &check.hint {
                println!("       Hint: {}", h);
            }
        }
    }
    checks.push(check);
}

/// The first transient failure a doctor probe met: its text and the typed verdict that made it transient.
type Transient = (String, crate::error::retry::RetryClass);

/// Keep the first transient failure of `e` in `slot`, so the doctor's exit stays retryable.
fn keep_first_transient(slot: &mut Option<Transient>, e: &anyhow::Error) {
    let class = crate::error::retry::classify_error(e);
    if slot.is_none() && class.is_transient() {
        *slot = Some((format!("{e:#}"), class));
    }
}

#[cfg(test)]
mod transient_tests {
    use crate::preflight::doctor;

    #[test]
    fn the_first_transient_failure_is_kept_and_a_permanent_one_is_not() {
        let transient = rivet_core::facade::test_stub::socket_failed(
            std::io::ErrorKind::ConnectionRefused,
            "connection refused",
        );
        let permanent = test_anyhow!("permission denied for table orders");
        let mut slot = None;
        doctor::keep_first_transient(&mut slot, &permanent);
        assert_eq!(slot, None);
        doctor::keep_first_transient(&mut slot, &transient);
        assert!(slot.as_ref().is_some_and(|(s, _)| s.contains("refused")));
        crate::preflight::doctor::keep_first_transient(
            &mut slot,
            &rivet_core::facade::test_stub::socket_failed(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            ),
        );
        assert!(
            slot.as_ref().is_some_and(|(s, _)| s.contains("refused")),
            "the first is kept"
        );
    }

    #[test]
    fn a_probe_failure_is_kept_by_its_typed_verdict_not_by_its_words() {
        use crate::error::{coded_over, codes, retry};
        let server = |retry| crate::error::server_said(None, retry, "x");
        let shutdown = server(retry::TRANSIENT_RECONNECT);
        let transient = coded_over(codes::SOURCE_QUERY_FAILED, "permission denied", &shutdown);
        let mut slot = None;
        doctor::keep_first_transient(&mut slot, &transient);
        assert!(slot.as_ref().is_some_and(|(_, c)| c.is_transient()));
        let denied = server(retry::PERMANENT);
        let permanent = coded_over(
            codes::SOURCE_QUERY_FAILED,
            "login timeout, connection reset, dns",
            &denied,
        );
        assert!(!retry::classify_error(&permanent).is_transient());
        let mut slot = None;
        doctor::keep_first_transient(&mut slot, &permanent);
        assert!(slot.is_none());
    }
}

/// What `run` would plan for every batch export and the stream of every CDC export of a config, one verdict per export; supplied by the caller above the preflight layer.
pub type RunPlanProbe<'a> = &'a dyn Fn(&Config, &str) -> Result<Vec<(String, Result<()>)>>;

/// Emit one check that carries no hint.
fn emit_named(
    checks: &mut Vec<DoctorCheck>,
    json: bool,
    name: impl Into<String>,
    ok: bool,
    detail: Option<String>,
) {
    let check = DoctorCheck {
        name: name.into(),
        ok,
        detail,
        hint: None,
    };
    emit_check(checks, json, check);
}

/// One `Run plan <export>` check per verdict the probe returns, and the first refusal among them.
fn run_plan_checks(
    config: &Config,
    config_path: &str,
    run_plan: RunPlanProbe<'_>,
    json: bool,
    checks: &mut Vec<DoctorCheck>,
) -> Option<anyhow::Error> {
    if !seeded!("doctor-skips-cursor-admission", false, true) {
        return None;
    }
    let mut refusal: Option<anyhow::Error> = None;
    let planned =
        run_plan(config, config_path).unwrap_or_else(|e| vec![("config".to_string(), Err(e))]);
    for (name, verdict) in planned {
        let (ok, detail) = match verdict {
            Ok(()) => (true, None),
            Err(e) => {
                let detail = trim_probe_error(&e);
                refusal.get_or_insert(e);
                (false, Some(detail))
            }
        };
        emit_named(checks, json, format!("Run plan {name}"), ok, detail);
    }
    refusal
}

/// Load the config; one that does not load ends the command.
fn config_check(config_path: &str, json: bool, checks: &mut Vec<DoctorCheck>) -> Result<Config> {
    match Config::load(config_path) {
        Ok(c) => {
            emit_named(checks, json, "Config parsed successfully", true, None);
            Ok(c)
        }
        Err(e) => {
            emit_named(
                checks,
                json,
                "Config error",
                false,
                Some(trim_probe_error(&e)),
            );
            if json {
                print_doctor_json(config_path, false, checks);
            }
            Err(crate::error::recoded(
                &e,
                crate::error::registered_code(&e)
                    .unwrap_or(crate::error::codes::CLI_PREFLIGHT_FAILED),
                "doctor: config check failed (see output above)",
            ))
        }
    }
}

pub fn doctor(
    sessions: &RunSessions,
    config_path: &str,
    json: bool,
    run_plan: RunPlanProbe<'_>,
) -> Result<()> {
    if !json {
        println!("rivet doctor: verifying auth for config '{}'", config_path);
        println!();
    }
    let mut checks: Vec<DoctorCheck> = Vec::new();

    let config = config_check(config_path, json, &mut checks)?;

    let mut all_ok = true;
    let mut source_ok = false;
    let mut transient: Option<Transient> = None;
    let config_dir = std::path::Path::new(config_path)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));

    match crate::state::StateStore::probe(config_path) {
        Ok(at) => emit_named(&mut checks, json, format!("State ({at})"), true, None),
        Err(e) => {
            all_ok = false;
            keep_first_transient(&mut transient, &e);
            emit_named(
                &mut checks,
                json,
                "State",
                false,
                Some(trim_probe_error(&e)),
            );
        }
    }

    let mut source_refusal = None;
    match check_source_auth(&config) {
        Ok(harm) => {
            source_ok = true;
            emit_check(
                &mut checks,
                json,
                DoctorCheck {
                    name: format!("Source auth ({:?})", config.source.source_type),
                    ok: true,
                    detail: None,
                    hint: None,
                },
            );
            note_harm_permission(&config, harm, json, |text| println!("{text}"));
        }
        Err(e) => {
            all_ok = false;
            keep_first_transient(&mut transient, &e);
            emit_check(&mut checks, json, failed_source_check(&e));
            source_refusal = Some(e).filter(crate::error::is_config_fault);
        }
    }

    let mut cursor_refusal = None;
    if source_ok && seeded!("doctor-skips-cursor-admission", false, true) {
        cursor_refusal = cursor_checks(sessions, &config, config_dir, json, &mut checks)?;
        all_ok &= cursor_refusal.is_none();
    }

    let run_refusal = source_ok
        .then(|| run_plan_checks(&config, config_path, run_plan, json, &mut checks))
        .flatten();
    all_ok &= run_refusal.is_none();

    let (stores_ok, store_refusal) =
        destination_checks(&config, json, &mut checks, &mut transient)?;
    all_ok &= stores_ok;

    let (cdc_checks, cdc_probe) = cdc_health::collect(&config, config_dir);
    transient = transient.or(cdc_probe.filter(|(_, class)| class.is_transient()));
    for c in cdc_checks {
        if !c.ok {
            all_ok = false;
        }
        emit_check(&mut checks, json, c);
    }

    if json {
        print_doctor_json(config_path, all_ok, &checks);
    } else {
        println!();
        if all_ok {
            println!("All checks passed.");
            println!("Next: rivet check -c {config_path}   # column-type & schema report");
        } else {
            println!("Some checks failed. Fix the issues above before running exports.");
        }
    }
    let refusals = [source_refusal, cursor_refusal, run_refusal, store_refusal];
    if let Some(refusal) = refusals.into_iter().flatten().next() {
        return Err(refusal);
    }
    if all_ok {
        Ok(())
    } else {
        Err(doctor_failure_error(transient))
    }
}

/// Check the cursor of every incremental export; the first refusal when one is refused.
fn cursor_checks(
    sessions: &RunSessions,
    config: &Config,
    config_dir: &std::path::Path,
    json: bool,
    checks: &mut Vec<DoctorCheck>,
) -> Result<Option<anyhow::Error>> {
    let mut cursor_refusal: Option<anyhow::Error> = None;
    let declared = crate::config::declared_exports(config, None)?;
    for a in admit_exports(sessions, config, &declared, config_dir) {
        let (ok, detail) = match &a.verdict {
            Ok(crate::plan::cursor_admission::Admission::Admitted) => (true, None),
            Ok(crate::plan::cursor_admission::Admission::Unverified(w)) => (true, Some(w.clone())),
            Err(e) => (false, Some(trim_probe_error(e))),
        };
        if let Err(e) = a.verdict {
            cursor_refusal.get_or_insert(e);
        }
        emit_check(
            checks,
            json,
            DoctorCheck {
                name: format!("Incremental cursor {}.{}", a.export, a.column),
                ok,
                detail,
                hint: None,
            },
        );
    }
    Ok(cursor_refusal)
}

/// Check each destination of the exports once; false when one is refused, with the first refusal of the config itself.
fn destination_checks(
    config: &Config,
    json: bool,
    checks: &mut Vec<DoctorCheck>,
    transient: &mut Option<Transient>,
) -> Result<(bool, Option<anyhow::Error>)> {
    let mut refusal = None;
    let mut all_ok = true;
    let mut seen_destinations: Vec<String> = Vec::new();
    let doctored = if seeded!("check-reads-declared-list-not-run-set", true, false) {
        config.exports.clone()
    } else {
        crate::config::declared_exports(config, None)?
    };
    for export in &doctored {
        let dest_key = crate::preflight::destination_identity(&export.destination);
        if seen_destinations.contains(&dest_key) {
            continue;
        }
        seen_destinations.push(dest_key);

        let label = match export.destination.destination_type {
            DestinationType::Local => format!(
                "Local({})",
                export.destination.path.as_deref().unwrap_or(".")
            ),
            DestinationType::S3 => format!(
                "S3({})",
                export.destination.bucket.as_deref().unwrap_or("?")
            ),
            DestinationType::Gcs => format!(
                "GCS({})",
                export.destination.bucket.as_deref().unwrap_or("?")
            ),
            DestinationType::Azure => format!(
                "Azure({})",
                export.destination.bucket.as_deref().unwrap_or("?")
            ),
            DestinationType::Stdout => {
                emit_check(
                    checks,
                    json,
                    DoctorCheck {
                        name: "Destination Stdout (streaming; no preflight needed)".into(),
                        ok: true,
                        detail: None,
                        hint: None,
                    },
                );
                continue;
            }
        };

        let expanded_dest = crate::plan::build::expand_destination_templates(
            export.destination.clone(),
            &export.name,
        );
        match check_destination_auth(&expanded_dest) {
            Ok(()) => {
                emit_check(
                    checks,
                    json,
                    DoctorCheck {
                        name: format!("Destination {}", label),
                        ok: true,
                        detail: None,
                        hint: None,
                    },
                );
            }
            Err(e) => {
                all_ok = false;
                keep_first_transient(transient, &e);
                let (category, detail, hint) = failed_store(&e, &expanded_dest);
                emit_check(
                    checks,
                    json,
                    DoctorCheck {
                        name: format!("Destination {} -- {}", label, category),
                        ok: false,
                        detail: Some(detail),
                        hint,
                    },
                );
                if refusal.is_none() {
                    refusal = Some(e).filter(crate::error::is_config_fault);
                }
            }
        }
    }
    Ok((all_ok, refusal))
}

/// The doctor's terminal error when a check failed: retryable only when a probe's typed verdict was transient.
fn doctor_failure_error(transient: Option<Transient>) -> anyhow::Error {
    match transient {
        Some((detail, class)) => anyhow::Error::new(
            crate::error::CodedError::new(
                crate::error::codes::CLI_PREFLIGHT_UNVERIFIED,
                format!(
                    "doctor: preflight failed on a transient error (see output above): {detail}"
                ),
            )
            .over(class),
        ),
        None => crate::error::coded(
            crate::error::codes::CLI_PREFLIGHT_FAILED,
            "doctor: one or more preflight checks failed (see output above)",
        ),
    }
}

/// The source auth probe; on success, the engine's harm-metrics advisory.
fn check_source_auth(config: &Config) -> Result<Option<HarmNote>> {
    let url = config.source.resolve_url()?;
    crate::source::warn_if_tls_disabled(&config.source);
    let engine = crate::engines::doctor_of(config.source.source_type);
    engine.check_source_auth(
        url.expose(),
        config.source.tls.as_ref(),
        config.source.mongo.as_ref(),
    )?;
    Ok(engine.harm_permission_note())
}

/// Advisory (never a `[FAIL]`, text mode only): say what an account that may not read its engine's harm metrics loses.
fn note_harm_permission(
    config: &Config,
    note: Option<HarmNote>,
    json: bool,
    say: impl FnOnce(&str),
) {
    let Some(note) = note.filter(|_| !json) else {
        return;
    };
    let Ok(url) = config.source.resolve_url() else {
        return;
    };
    if let Some(false) = (note.sample)(url.expose(), config.source.tls.as_ref()) {
        say(note.text);
    }
}

fn check_destination_auth(dest: &crate::config::DestinationConfig) -> Result<()> {
    let d = crate::destination::create_destination_for_probe(dest)?;
    write_destination_probe(d.as_ref(), dest)
}

/// Write the doctor probe through `d` from a file only this call owns, then remove the destination copy.
fn write_destination_probe(
    d: &dyn crate::destination::Destination,
    dest: &crate::config::DestinationConfig,
) -> Result<()> {
    let probe_key = crate::manifest::DOCTOR_PROBE_FILENAME;
    let tmp =
        crate::destination::ScratchFile::holding(b"ok").or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    seeded!(
        "doctor-probe-fixed-temp-path",
        crate::seeded::through_shared_probe(probe_key, |shared| d.write(shared, probe_key)),
        d.write(tmp.path(), probe_key)
    )?;
    log::debug!("doctor: probe write succeeded, cleaning up");
    remove_destination_probe(dest, probe_key);
    Ok(())
}

/// Resolve the local destination root the way `LocalDestination::new` does.
fn local_base_path(dest: &crate::config::DestinationConfig) -> String {
    dest.path
        .clone()
        .or_else(|| dest.prefix.clone())
        .unwrap_or_else(|| ".".to_string())
}

/// Best-effort removal of the destination-side write-probe (FINDING #26).
fn remove_destination_probe(dest: &crate::config::DestinationConfig, probe_key: &str) {
    match dest.destination_type {
        DestinationType::Local => {
            let probe_path = std::path::Path::new(&local_base_path(dest)).join(probe_key);
            match std::fs::remove_file(&probe_path) {
                Ok(()) => log::debug!("doctor: removed destination probe {}", probe_path.display()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => log::warn!(
                    "doctor: could not remove destination probe {} (left at prefix): {e}",
                    probe_path.display()
                ),
            }
        }
        DestinationType::Stdout => {}
        DestinationType::S3 | DestinationType::Gcs | DestinationType::Azure => {
            log::debug!(
                "doctor: destination probe '{probe_key}' left at the {:?} prefix \
                 (no object-delete on this backend); manifest reconcile filters it from listings",
                dest.destination_type
            );
        }
    }
}

/// The failed check of a source that gave `err`: a failed connect is named by its cause, with the cause's advice as the hint.
fn failed_source_check(err: &anyhow::Error) -> DoctorCheck {
    let (category, detail, hint) = match crate::error::connect_failure(err) {
        Some(failed) => (
            failed.category(),
            failed.without_advice(),
            Some(failed.advice().to_string()),
        ),
        None => ("error".to_string(), trim_probe_error(err), None),
    };
    DoctorCheck {
        name: format!("Source {category}"),
        ok: false,
        detail: Some(detail),
        hint,
    }
}

/// The category, the detail and the hint of a failed probe of `dest`: a failed connect tells its own, any other error is read by its category.
fn failed_store(
    err: &anyhow::Error,
    dest: &crate::config::DestinationConfig,
) -> (String, String, Option<String>) {
    if let Some(failed) = crate::error::store_connect_failure(err) {
        let hint = Some(failed.advice().to_string());
        return (failed.category(), failed.verdict(), hint);
    }
    let category = categorize_dest_error(err, dest);
    let hint = destination_error_hint(category, dest).map(str::to_string);
    (category.to_string(), trim_probe_error(err), hint)
}

/// The lower-cased text of `err` without the words that hold a `/`: they are the operator's own paths and URLs.
fn words_of_the_store(err: &anyhow::Error) -> String {
    let said = format!("{err:#}").to_lowercase();
    let kept: Vec<&str> = said
        .split_whitespace()
        .filter(|w| !w.contains('/'))
        .collect();
    kept.join(" ")
}

/// The category of a missing place of `dest`.
fn absent_category(dest: &crate::config::DestinationConfig) -> &'static str {
    match dest.destination_type {
        DestinationType::S3 | DestinationType::Gcs => "bucket not found",
        DestinationType::Azure => "container not found",
        DestinationType::Local | DestinationType::Stdout => "path not found",
    }
}

/// The category of a failed destination probe, read from the store's typed answer and then from its words.
pub(super) fn categorize_dest_error(
    err: &anyhow::Error,
    dest: &crate::config::DestinationConfig,
) -> &'static str {
    use crate::error::retry::{StoreVerdict, store_verdict};
    use crate::error::{codes, error_code, states_code};
    if error_code(err) == Some(codes::DEST_CONTAINER_NOT_FOUND.id) {
        return absent_category(dest);
    }
    match store_verdict(err) {
        Some(StoreVerdict::Denied) => return "auth error",
        Some(StoreVerdict::NotFound) => return absent_category(dest),
        None => {}
    }
    let msg = words_of_the_store(err);
    if msg.contains("already expired") && msg.contains("sas") {
        return "sas expired";
    }
    if matches!(
        dest.destination_type,
        DestinationType::Local | DestinationType::Stdout
    ) && (msg.contains("permission denied")
        || msg.contains("permissiondenied")
        || msg.contains("os error 13"))
    {
        return "permission error";
    }
    if msg.contains("credential")
        || msg.contains("permission denied")
        || msg.contains("permissiondenied")
        || msg.contains("access denied")
        || msg.contains("unauthorized")
        || msg.contains("forbidden")
        || msg.contains("invalid_grant")
        || msg.contains("token")
        || msg.contains("invalidaccesskeyid")
        || states_code(&msg, "403")
    {
        "auth error"
    } else if msg.contains("not found") || msg.contains("nosuchbucket") || states_code(&msg, "404")
    {
        absent_category(dest)
    } else if msg.contains("connect")
        || msg.contains("refused")
        || msg.contains("timed out")
        || msg.contains("endpoint")
        || msg.contains("error sending request")
        || msg.contains("send http request")
    {
        "connectivity error"
    } else {
        "error"
    }
}

/// Map a categorised destination error (+ raw text) to an actionable hint.
pub(super) fn destination_error_hint(
    category: &'static str,
    dest: &crate::config::DestinationConfig,
) -> Option<&'static str> {
    match category {
        "sas expired" => Some(
            "Azure SAS token is expired or near-expiry. Generate a new SAS via `az storage container generate-sas --permissions rwdlc --expiry <future-date>` and re-export AZURE_STORAGE_SAS_TOKEN.",
        ),
        "permission error" => Some("Verify filesystem permissions on the destination directory."),
        "auth error" => Some(match dest.destination_type {
            DestinationType::S3 => {
                "Verify AWS credentials resolve (env / profile / instance role) and that the role has s3:PutObject + s3:GetObject + s3:ListBucket on the prefix. See docs/cloud-permissions.md."
            }
            DestinationType::Gcs => {
                "Verify the service account credentials resolve (ADC / env / explicit credentials_file) and that the principal has storage.objects.{create,get,list} on the bucket. See docs/cloud-permissions.md."
            }
            DestinationType::Azure => {
                "Verify Azure credentials. Account-key auth: check account_key_env. SAS auth: regenerate the SAS with rwdlc permissions and a future expiry. See docs/cloud-permissions.md."
            }
            DestinationType::Local | DestinationType::Stdout => {
                "Verify filesystem permissions on the destination directory."
            }
        }),
        "bucket not found" | "container not found" => Some(match dest.destination_type {
            DestinationType::S3 => {
                "Bucket must already exist; rivet does NOT auto-create. `aws s3 mb s3://<bucket>` (with the right region) before running."
            }
            DestinationType::Gcs => {
                "Bucket must already exist; rivet does NOT auto-create. `gcloud storage buckets create gs://<bucket>` before running."
            }
            DestinationType::Azure => {
                "Container must already exist; rivet does NOT auto-create. `az storage container create --account-name <acct> --name <container>` before running."
            }
            DestinationType::Local | DestinationType::Stdout => {
                "Path / bucket / container must already exist."
            }
        }),
        "connectivity error" if dest.endpoint.is_some() => Some(
            "Verify that the host and port in `endpoint:` answer from this machine. When a private CA signed the store's certificate, name that CA in `ca_file:`.",
        ),
        "connectivity error" => Some(match dest.destination_type {
            DestinationType::S3 => {
                "Verify endpoint and region. For your own S3-compatible store set `endpoint:` and `allow_remote_endpoint: true`, and `ca_file:` when a private CA signed its certificate. For AWS, ensure `region:` matches the bucket's region — cross-region writes fail with a confusing redirect error."
            }
            DestinationType::Gcs => {
                "Verify network reachability to storage.googleapis.com. If using a custom endpoint, set `endpoint:` and `allow_remote_endpoint: true`."
            }
            DestinationType::Azure => {
                "Verify network reachability to <account>.blob.core.windows.net. For a sovereign cloud set `endpoint:` and `allow_remote_endpoint: true`; for Azurite, `endpoint:` alone."
            }
            DestinationType::Local | DestinationType::Stdout => {
                "Verify network reachability to the destination."
            }
        }),
        "path not found" => Some(
            "Parent directory must exist. Create it with `mkdir -p` before running, or use a different `path:` in your config.",
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::config::capability::EngineCapabilities as _;
    use crate::config::{Config, DestinationType, SourceType};
    use crate::destination::trim_probe_error;
    use crate::error::Result;
    use crate::preflight::doctor::destination_checks;
    use crate::preflight::doctor::{
        Transient, categorize_dest_error, check_destination_auth, check_source_auth,
        destination_error_hint, doctor, doctor_failure_error, emit_check, failed_source_check,
        failed_store, note_harm_permission, remove_destination_probe, run_plan_checks,
        write_destination_probe,
    };
    use crate::source::preflight::{DoctorCheck, HarmNote};

    /// A check's detail is redacted where it is recorded, so the text line and the JSON report carry the same masked string.
    #[test]
    fn a_recorded_check_carries_no_password() {
        let mut checks = Vec::new();
        emit_check(
            &mut checks,
            true,
            DoctorCheck {
                name: "Source auth error".into(),
                ok: false,
                detail: Some(
                    "nothing is listening on host=h port=1 user=u password=S3cr3tPw dbname=d"
                        .into(),
                ),
                hint: None,
            },
        );
        assert_eq!(
            checks[0].detail.as_deref(),
            Some("nothing is listening on host=h port=1 user=u password=*** dbname=d")
        );
    }

    /// `run_plan_checks` records one `Run plan <export>` check per verdict, returns the first refusal, and turns a failed probe into a `config` check.
    #[test]
    fn run_plan_checks_records_each_verdict_and_returns_the_first_refusal() {
        let config = Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n\
             \x20 - name: a\n    table: t\n    mode: full\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out }\n",
        )
        .expect("the fixture config loads");
        let mixed = |_: &Config, _: &str| -> Result<Vec<(String, Result<()>)>> {
            Ok(vec![
                ("a".to_string(), Ok(())),
                ("b".to_string(), Err(test_anyhow!("first refusal"))),
                ("c".to_string(), Err(test_anyhow!("second refusal"))),
            ])
        };
        let mut checks = Vec::new();
        let refusal = run_plan_checks(&config, "rivet.yaml", &mixed, true, &mut checks)
            .expect("the first refusal is returned");
        assert_eq!(format!("{refusal:#}"), "first refusal");
        let seen: Vec<_> = checks
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.ok,
                    c.detail.as_deref(),
                    c.hint.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            seen,
            vec![
                ("Run plan a", true, None, None),
                ("Run plan b", false, Some("first refusal"), None),
                ("Run plan c", false, Some("second refusal"), None),
            ]
        );

        let clean = |_: &Config, _: &str| -> Result<Vec<(String, Result<()>)>> {
            Ok(vec![("a".to_string(), Ok(()))])
        };
        let mut checks = Vec::new();
        assert!(run_plan_checks(&config, "rivet.yaml", &clean, true, &mut checks).is_none());
        assert_eq!(checks.len(), 1);
        assert!(checks[0].ok);

        let broken = |_: &Config, _: &str| -> Result<Vec<(String, Result<()>)>> {
            Err(test_anyhow!("probe failed"))
        };
        let mut checks = Vec::new();
        let refusal = run_plan_checks(&config, "rivet.yaml", &broken, true, &mut checks)
            .expect("a failed probe is a refusal");
        assert_eq!(format!("{refusal:#}"), "probe failed");
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].name, "Run plan config");
        assert!(!checks[0].ok);
    }

    /// Every `tls.mode` a TLS hint names is one the loader accepts.
    #[test]
    fn every_tls_mode_a_tls_hint_names_is_one_the_loader_accepts() {
        for engine in SourceType::ALL {
            let hint = engine.connect_hints().tls;
            assert!(hint.contains("`tls."), "{engine:?}: {hint}");
            for named in hint.split("`tls.mode: ").skip(1) {
                let mode = named.split('`').next().unwrap();
                serde_yaml_ng::from_str::<crate::config::TlsMode>(mode).unwrap_or_else(|e| {
                    panic!(
                        "{engine:?} hint names `tls.mode: {mode}`, which the loader refuses: {e}"
                    )
                });
            }
        }
    }

    /// A failed connect of any engine is named by its cause, with the cause's advice as the hint and once only; any other failure keeps its words and gets no hint.
    #[test]
    fn a_failed_source_is_named_by_its_cause() {
        use crate::error::{ConnectCause, Said};
        for engine in SourceType::ALL {
            let url = "x://u:p@db.invalid:1/d";
            for cause in ConnectCause::ALL {
                let said = Said::of(&test_anyhow!("driver words"));
                let err = crate::config::dial::source_dial_failed(engine, url, cause, said)
                    .context("outer");
                let check = failed_source_check(&err);
                let hint = check.hint.expect("a hint");
                let detail = check.detail.expect("a detail");
                assert!(!check.ok && !hint.is_empty(), "{engine:?} {cause:?}");
                assert!(!detail.contains(&hint), "{detail}");
                assert!(detail.contains("(driver: driver words)"), "{detail}");
                assert!(format!("{err:#}").contains(&hint), "{err:#}");
                let named = match cause {
                    ConnectCause::LoginRefused => "Source auth error",
                    ConnectCause::DatabaseUnknown if engine == SourceType::Oracle => {
                        "Source unknown service"
                    }
                    ConnectCause::DatabaseUnknown => "Source unknown database",
                    ConnectCause::HostUnknown
                    | ConnectCause::PortClosed
                    | ConnectCause::NoAnswer => "Source connectivity error",
                    ConnectCause::TlsFailed => "Source TLS error",
                    ConnectCause::ServerBusy => "Source transient",
                    ConnectCause::Other => "Source error",
                };
                assert_eq!(check.name, named, "{engine:?} {cause:?}");
            }
        }
        let other = failed_source_check(&test_anyhow!("no such thing"));
        assert_eq!((other.name.as_str(), other.hint), ("Source error", None));
        assert_eq!(other.detail.as_deref(), Some("no such thing"));
    }

    /// The advisory is said in text mode, and only when the account was asked and may not read the metrics.
    #[test]
    fn the_harm_advisory_is_said_only_on_a_definite_no() {
        let config = |url: &str| {
            Config::from_yaml(&format!(
                "source: {{ type: postgres, {url} }}\nexports:\n  - name: a\n    table: t\n    \
                 format: parquet\n    destination: {{ type: local, path: ./out }}\n"
            ))
            .expect("the fixture config loads")
        };
        let reachable = config("url: \"postgresql://u:p@127.0.0.1:1/db\"");
        let unset = config("url_env: RIVET_DOCTOR_HARM_NOTE_UNSET_URL");
        let note = |sample| HarmNote {
            sample,
            text: "advice",
        };
        let said =
            |config: &Config,
             sample: fn(&str, Option<&crate::config::TlsConfig>) -> Option<bool>| {
                let mut out = Vec::new();
                note_harm_permission(config, Some(note(sample)), false, |t| {
                    out.push(t.to_string())
                });
                out
            };
        assert_eq!(said(&reachable, |_, _| Some(false)), ["advice"]);
        assert!(said(&reachable, |_, _| Some(true)).is_empty());
        assert!(said(&reachable, |_, _| None).is_empty());
        assert!(said(&unset, |_, _| Some(false)).is_empty());
        note_harm_permission(&reachable, None, false, |t| {
            panic!("no engine note, yet said {t}")
        });
        let denied = note(|_, _| Some(false));
        note_harm_permission(&reachable, Some(denied), true, |t| {
            panic!("--json, yet said {t}")
        });
    }

    /// An unreachable server fails the source auth probe; each engine's own refusal is tested in `src/engines.rs`.
    #[test]
    fn source_auth_of_an_unreachable_server_fails() {
        let config = Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\nexports:\n  - name: a\n    table: t\n    \
             format: parquet\n    destination: { type: local, path: ./out }\n",
        )
        .expect("the fixture config loads");
        assert!(check_source_auth(&config).is_err());
    }

    fn transient_probe(detail: &str) -> Transient {
        (
            detail.to_string(),
            crate::error::retry::RetryClass::Transient {
                needs_reconnect: true,
                extra_delay_ms: 0,
            },
        )
    }

    #[test]
    fn doctor_stops_carry_their_codes() {
        let err = doctor_failure_error(None);
        crate::error::assert_coded(&err, "RIVET_CLI_PREFLIGHT_FAILED", 1);
        let err = doctor_failure_error(Some(transient_probe("connection refused (os error 61)")));
        crate::error::assert_coded(&err, "RIVET_CLI_PREFLIGHT_UNVERIFIED", 2);
        let err = doctor(
            &crate::engines::sessions(),
            "/nonexistent/rivet-doctor-test.yaml",
            false,
            &|_, _| Ok(vec![]),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_FILE_UNREADABLE", 1);
    }

    #[test]
    fn doctor_transient_failure_classifies_as_retryable_exit_2() {
        let transient =
            doctor_failure_error(Some(transient_probe("connection refused (os error 61)")));
        assert!(
            crate::error::retry::classify_error(&transient).is_transient(),
            "a transient probe failure must classify Retryable (exit 2): {transient:#}"
        );
        let generic = doctor_failure_error(None);
        assert!(
            !crate::error::retry::classify_error(&generic).is_transient(),
            "a non-transient failure must stay Generic (exit 1): {generic:#}"
        );
    }

    #[test]
    fn roast_doctor_write_probes_each_distinct_local_destination_path() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let config_dir = tempfile::tempdir().unwrap();

        let leaf_a = dir_a.path().join("probe_here");
        let leaf_b = dir_b.path().join("probe_here");

        let yaml = format!(
            r#"
source:
  type: postgres
  url_env: RIVET_ROAST_DOCTOR_DEDUP_UNSET_URL_ENV
exports:
  - name: roast_dest_a
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: "{a}"
  - name: roast_dest_b
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: "{b}"
"#,
            a = leaf_a.display(),
            b = leaf_b.display(),
        );
        let config_path = config_dir.path().join("rivet.yaml");
        std::fs::write(&config_path, yaml).unwrap();

        let err = doctor(
            &crate::engines::sessions(),
            config_path.to_str().unwrap(),
            false,
            &|_, _| Ok(vec![]),
        )
        .expect_err("an unresolvable source must fail doctor, not pass it");
        crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);

        let probe = crate::manifest::DOCTOR_PROBE_FILENAME;

        for (label, leaf) in [("first", &leaf_a), ("second", &leaf_b)] {
            assert!(
                leaf.exists(),
                "doctor never write-probed the {label} local destination {} — its dedup key \
                 must include `path`; a key that omits it collapses both local destinations to \
                 one entry and only probes the first, so an unwritable second directory would \
                 pass doctor and fail at run time",
                leaf.display()
            );
            assert!(
                !leaf.join(probe).exists(),
                "doctor left its write-probe `{probe}` at the {label} destination {} \
                 (FINDING #26: it must remove the destination-side probe, not only the local temp)",
                leaf.display()
            );
            assert!(
                std::fs::read_dir(leaf).unwrap().next().is_none(),
                "doctor must leave the {label} destination {} exactly as it created it (empty)",
                leaf.display()
            );
        }
    }

    fn dest_of(t: DestinationType) -> crate::config::DestinationConfig {
        crate::config::DestinationConfig {
            destination_type: t,
            ..Default::default()
        }
    }

    #[test]
    fn audit_s3_permission_denied_403_is_auth_with_hint() {
        let dest = dest_of(DestinationType::S3);
        let err = test_anyhow!(
            "PermissionDenied at write => InvalidAccessKeyId, status: 403, https://bucket.s3.amazonaws.com/probe"
        );
        let cat = categorize_dest_error(&err, &dest);
        assert_eq!(
            cat, "auth error",
            "S3 'PermissionDenied/InvalidAccessKeyId/403' must categorize as auth; categorizer returned {:?}",
            cat
        );
        let hint = destination_error_hint(cat, &dest);
        assert!(
            hint.is_some(),
            "no actionable hint produced for S3 auth failure (category {:?}); operator gets no next step",
            cat
        );
    }

    #[test]
    fn audit_azure_send_request_error_is_connectivity_with_hint() {
        let dest = dest_of(DestinationType::Azure);
        let err =
            test_anyhow!("error sending request for url (https://x.blob.core.windows.net/probe)");
        let cat = categorize_dest_error(&err, &dest);
        assert_eq!(
            cat, "connectivity error",
            "Azure 'error sending request for url' must categorize as connectivity; categorizer returned {:?}",
            cat
        );
        let hint = destination_error_hint(cat, &dest);
        assert!(
            hint.is_some(),
            "no actionable hint produced for Azure connectivity failure (category {:?})",
            cat
        );
    }

    #[test]
    fn audit_dest_connection_refused_is_connectivity_with_hint() {
        let dest = dest_of(DestinationType::S3);
        let err = test_anyhow!("connection refused");
        let cat = categorize_dest_error(&err, &dest);
        assert_eq!(
            cat, "connectivity error",
            "'connection refused' must stay connectivity; categorizer returned {:?}",
            cat
        );
        let hint = destination_error_hint(cat, &dest);
        assert!(
            hint.is_some(),
            "no actionable hint produced for 'connection refused' (category {:?})",
            cat
        );
    }

    /// A store host that does not resolve is said so, with the setting to correct as the hint; a port nobody listens on keeps the endpoint hint.
    #[test]
    fn a_store_host_that_does_not_resolve_is_said_so() {
        for ty in [DestinationType::S3, DestinationType::Gcs] {
            let probe = |endpoint: &str| {
                let dest = crate::config::DestinationConfig {
                    bucket: Some("b".into()),
                    region: Some("us-east-1".into()),
                    endpoint: Some(endpoint.into()),
                    allow_anonymous: true,
                    ..dest_of(ty)
                };
                failed_store(&check_destination_auth(&dest).unwrap_err(), &dest)
            };
            let (category, detail, hint) = probe("http://rivet-no-such-host.invalid:9000");
            assert_eq!(category, "connectivity error");
            assert_eq!(detail, "cannot resolve host `rivet-no-such-host.invalid`");
            assert!(hint.unwrap().contains("host name in `endpoint:`"));
            let (category, detail, hint) = probe("http://127.0.0.1:1");
            assert_eq!(category, "connectivity error");
            assert!(!detail.contains("resolve"), "{detail}");
            assert!(hint.unwrap().contains("host and port in `endpoint:`"));
        }
    }

    /// A store that does not answer at the `endpoint:` of the config is named by that setting, never by the provider's own host or as a setting still to be made.
    #[test]
    fn a_silent_store_is_blamed_on_the_endpoint_the_config_names() {
        for ty in [
            DestinationType::S3,
            DestinationType::Gcs,
            DestinationType::Azure,
        ] {
            let provider = destination_error_hint("connectivity error", &dest_of(ty)).unwrap();
            assert!(provider.contains("allow_remote_endpoint"), "{provider}");
            let own = crate::config::DestinationConfig {
                endpoint: Some("https://store.corp.example".into()),
                ..dest_of(ty)
            };
            let hint = destination_error_hint("connectivity error", &own).unwrap();
            assert!(
                hint.contains("in `endpoint:`") && hint.contains("`ca_file:`"),
                "{hint}"
            );
            for wrong in ["googleapis", "windows.net", "AWS", "allow_remote_endpoint"] {
                assert!(!hint.contains(wrong), "{hint}");
            }
        }
    }

    #[test]
    fn dest_no_space_permissiondenied_is_auth() {
        let dest = dest_of(DestinationType::Gcs);
        let err = test_anyhow!("PermissionDenied (persistent) at write");
        assert_eq!(categorize_dest_error(&err, &dest), "auth error");
        assert!(destination_error_hint("auth error", &dest).is_some());
    }

    #[test]
    fn dest_send_http_request_is_connectivity() {
        let dest = dest_of(DestinationType::S3);
        let err = test_anyhow!("failed to send http request to the store");
        assert_eq!(categorize_dest_error(&err, &dest), "connectivity error");
    }

    #[test]
    fn dest_404_stays_bucket_not_found_after_403_needle_added() {
        let dest = dest_of(DestinationType::S3);
        let err = test_anyhow!("NoSuchBucket, status: 404");
        assert_eq!(categorize_dest_error(&err, &dest), "bucket not found");
    }

    /// The verdict on a store nothing answers for is the same whatever the operator called the prefix.
    #[test]
    fn a_prefix_never_decides_the_category_of_an_unreachable_store() {
        const KEY: &str = "RIVET_TEST_DOCTOR_UNREACHABLE_AZURE_KEY";
        crate::host_env::set(KEY, "a2V5");
        for t in [
            DestinationType::S3,
            DestinationType::Gcs,
            DestinationType::Azure,
        ] {
            let azure = t == DestinationType::Azure;
            for prefix in [
                "plain/",
                "403/",
                "day403/",
                "n404/",
                "token_events/",
                "credentials/",
                "not found/",
            ] {
                let dest = crate::config::DestinationConfig {
                    bucket: Some("b".into()),
                    prefix: Some(prefix.into()),
                    endpoint: Some("http://127.0.0.1:1".into()),
                    region: Some("us-east-1".into()),
                    account_name: azure.then(|| "acct".to_string()),
                    account_key_env: azure.then(|| KEY.to_string()),
                    allow_anonymous: !azure,
                    ..dest_of(t)
                };
                let err = check_destination_auth(&dest).expect_err("nothing listens on port 1");
                assert_eq!(
                    categorize_dest_error(&err, &dest),
                    "connectivity error",
                    "{t:?} under '{prefix}': {err:#}"
                );
            }
        }
    }

    /// Each word of an untyped refusal decides the category without the help of another.
    #[test]
    fn one_word_of_an_untyped_refusal_is_enough() {
        for (said, want) in [
            ("InvalidAccessKeyId", "auth error"),
            ("the store answered 403", "auth error"),
            ("bad token", "auth error"),
            ("NoSuchBucket", "bucket not found"),
            ("the store answered 404", "bucket not found"),
        ] {
            let err = test_anyhow!("{said}");
            assert_eq!(
                categorize_dest_error(&err, &dest_of(DestinationType::S3)),
                want,
                "{said}"
            );
        }
    }

    /// An absent bucket is reported by its code, whatever its name holds.
    #[test]
    fn an_absent_bucket_named_after_a_credential_is_not_an_auth_error() {
        for (t, want) in [
            (DestinationType::S3, "bucket not found"),
            (DestinationType::Gcs, "bucket not found"),
            (DestinationType::Azure, "container not found"),
        ] {
            let err = crate::error::coded(
                crate::error::codes::DEST_CONTAINER_NOT_FOUND,
                "token credentials: the bucket or container does not exist",
            );
            assert_eq!(categorize_dest_error(&err, &dest_of(t)), want);
        }
    }

    #[test]
    fn remove_destination_probe_local_deletes_the_probe_object() {
        let dir = tempfile::tempdir().unwrap();
        let probe_key = crate::manifest::DOCTOR_PROBE_FILENAME;
        std::fs::write(dir.path().join(probe_key), b"ok").unwrap();
        let dest = crate::config::DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        remove_destination_probe(&dest, probe_key);
        assert!(
            std::fs::read_dir(dir.path()).unwrap().next().is_none(),
            "destination prefix must be left exactly as doctor found it (empty)"
        );
    }

    #[test]
    fn remove_destination_probe_local_uses_prefix_when_path_unset() {
        let dir = tempfile::tempdir().unwrap();
        let probe_key = crate::manifest::DOCTOR_PROBE_FILENAME;
        std::fs::write(dir.path().join(probe_key), b"ok").unwrap();
        let dest = crate::config::DestinationConfig {
            destination_type: DestinationType::Local,
            prefix: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        remove_destination_probe(&dest, probe_key);
        assert!(
            !dir.path().join(probe_key).exists(),
            "cleanup must follow the same base-path resolution as the writer"
        );
    }

    fn local_dest_at(path: &std::path::Path) -> crate::config::DestinationConfig {
        crate::config::DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(path.to_string_lossy().into_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn parallel_destination_probes_on_separate_local_destinations_all_succeed() {
        let outcomes: Vec<std::result::Result<(), String>> = std::thread::scope(|s| {
            let workers: Vec<_> = (0..12)
                .map(|_| {
                    s.spawn(|| {
                        (0..150)
                            .map(|_| {
                                let dir = tempfile::tempdir().unwrap();
                                check_destination_auth(&local_dest_at(dir.path()))
                                    .map_err(|e| format!("{e:#}"))
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|w| w.join().unwrap())
                .collect()
        });
        let succeeded = outcomes.iter().filter(|o| o.is_ok()).count();
        assert_eq!(
            (succeeded, outcomes.iter().find_map(|o| o.clone().err())),
            (1800, None)
        );
    }

    struct NestingStore {
        nest: std::sync::atomic::AtomicBool,
        staged: std::sync::Mutex<Vec<std::path::PathBuf>>,
    }

    impl crate::destination::Destination for NestingStore {
        fn write(
            &self,
            local_path: &std::path::Path,
            _remote_key: &str,
        ) -> Result<crate::destination::WriteOutcome> {
            self.staged.lock().unwrap().push(local_path.to_path_buf());
            if self.nest.swap(false, std::sync::atomic::Ordering::SeqCst) {
                write_destination_probe(self, &dest_of(DestinationType::S3))?;
                let staged = self.staged.lock().unwrap();
                assert_ne!(staged[0], staged[1], "two probes staged at one path");
            }
            assert_eq!(
                std::fs::read(local_path).map_err(anyhow::Error::uncoded)?,
                b"ok"
            );
            Ok(crate::destination::WriteOutcome::default())
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            crate::destination::DestinationCapabilities {
                commit_protocol: crate::destination::WriteCommitProtocol::FinalizeOnClose,
                idempotent_overwrite: true,
                retry_safe: true,
                partial_write_risk: false,
            }
        }

        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            let _ = prefix;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "list_prefix is not supported by this destination backend"
            )
        }

        fn read(&self, key: &str) -> Result<Vec<u8>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "read is not supported by this destination backend"
            )
        }

        fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "head is not supported by this destination backend"
            )
        }

        fn remove(&self, key: &str) -> Result<()> {
            let _ = key;
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "remove is not supported by this destination backend"
            )
        }

        fn r#move(&self, from: &str, to: &str) -> Result<()> {
            let _ = (from, to);
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_DEST_INVARIANT,
                "move is not supported by this destination backend"
            )
        }

        fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
            Ok(0)
        }
    }

    #[test]
    fn a_probe_that_another_probe_completes_inside_is_still_read_by_a_store() {
        let store = NestingStore {
            nest: std::sync::atomic::AtomicBool::new(true),
            staged: std::sync::Mutex::new(Vec::new()),
        };
        let dest = dest_of(DestinationType::S3);
        assert_eq!(
            write_destination_probe(&store, &dest).map_err(|e| format!("{e:#}")),
            Ok(())
        );
    }

    #[test]
    fn destination_probe_on_a_local_prefix_leaves_the_prefix_empty() {
        let dir = tempfile::tempdir().unwrap();
        check_destination_auth(&local_dest_at(dir.path())).unwrap();
        assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    }

    #[test]
    fn destination_probe_on_a_prefix_that_is_a_file_fails_with_the_write_error() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, b"x").unwrap();
        let err = check_destination_auth(&local_dest_at(&blocker)).unwrap_err();
        let text = trim_probe_error(&err);
        assert_eq!(text, "File exists (os error 17)");
        assert!(blocker.is_file());
    }

    #[test]
    fn remove_destination_probe_missing_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        let dest = crate::config::DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        remove_destination_probe(&dest, crate::manifest::DOCTOR_PROBE_FILENAME);
        assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    }

    #[test]
    fn local_permission_denied_is_permission_error_not_auth() {
        let dest = dest_of(DestinationType::Local);
        let err = test_anyhow!("Permission denied (os error 13)");
        let cat = categorize_dest_error(&err, &dest);
        assert_eq!(
            cat, "permission error",
            "a local FS `os error 13` is a directory-permission problem, not auth; got {cat:?}"
        );
        assert!(
            destination_error_hint(cat, &dest).is_some(),
            "permission error must still surface the filesystem-permissions hint"
        );
    }

    #[test]
    fn cloud_permission_denied_stays_auth_error() {
        for t in [
            DestinationType::S3,
            DestinationType::Gcs,
            DestinationType::Azure,
        ] {
            let dest = dest_of(t);
            let err = test_anyhow!("PermissionDenied at write");
            assert_eq!(
                categorize_dest_error(&err, &dest),
                "auth error",
                "cloud permission denial must remain auth for {t:?}"
            );
        }
    }

    #[test]
    fn trim_probe_error_strips_http_response_parts_and_headers() {
        let raw = "PermissionDenied (persistent) at write, context: { uri: https://b.s3.amazonaws.com/probe, response: Parts { status: 403, version: HTTP/1.1, headers: {\"x-amz-request-id\": \"ABC123\", \"content-type\": \"application/xml\"} }, service: s3 } => InvalidAccessKeyId";
        let err = test_anyhow!("{raw}");
        let out = trim_probe_error(&err);
        assert!(
            !out.contains("Parts {") && !out.to_lowercase().contains("headers: {"),
            "trimmed error still leaks the HTTP response dump: {out:?}"
        );
        assert!(
            !out.contains('\n'),
            "trimmed error must be a single line: {out:?}"
        );
        assert!(
            out.starts_with("PermissionDenied (persistent) at write"),
            "trimmed error must keep the meaningful root-cause prefix: {out:?}"
        );
    }

    #[test]
    fn trim_probe_error_leaves_clean_message_intact() {
        let err = test_anyhow!("error connecting to server: Connection refused (os error 61)");
        assert_eq!(
            trim_probe_error(&err),
            "error connecting to server: Connection refused (os error 61)"
        );
    }

    #[test]
    fn trim_probe_error_caps_unbounded_line() {
        let err = test_anyhow!("{}", "x".repeat(5000));
        let out = trim_probe_error(&err);
        assert!(
            out.chars().count() <= 1201,
            "line not capped: {} chars",
            out.chars().count()
        );
        assert!(
            out.ends_with('…'),
            "capped line must signal truncation: {out:?}"
        );
    }

    #[test]
    fn trim_probe_error_preserves_multiline_hint_verbatim() {
        let err = test_anyhow!(
            "chunked mode needs one of:\n  - chunk_column: <int col>\n  - chunk_by_key: <col>\n  - chunk_count: <n>"
        );
        let out = trim_probe_error(&err);
        assert!(out.contains("chunk_column"), "got: {out:?}");
        assert!(out.contains("chunk_by_key"), "got: {out:?}");
        assert!(
            out.contains("chunk_count"),
            "all options preserved: {out:?}"
        );
        assert!(out.contains('\n'), "newlines preserved: {out:?}");
    }

    #[test]
    fn config_load_failure_returns_pointer_not_duplicate_message() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "source: not-a-mapping\n").unwrap();
        let err = doctor(
            &crate::engines::sessions(),
            cfg.to_str().unwrap(),
            false,
            &|_, _| Ok(vec![]),
        )
        .expect_err("doctor must return Err when the config fails to load");
        let msg = err.to_string();
        assert!(
            msg.contains("doctor: config check failed") && msg.contains("see output above"),
            "returned error must be the one-line pointer (so `main` does not double-print the \
             config error); got {msg:?}"
        );
    }
    /// A destination whose named secret is unset is kept as the refusal of the config, which `run` ends with.
    #[test]
    fn a_destination_secret_that_is_unset_is_the_refusal_of_the_config() {
        let config = Config::from_yaml(
            "source: { type: postgres, url: 'postgresql://u@localhost/d' }\nexports:\n  - { name: t, \
             query: 'SELECT 1', format: csv, destination: { type: s3, bucket: b, region: r, \
             access_key_env: RIVET_DOCTOR_UNSET_KEY, secret_key_env: RIVET_DOCTOR_UNSET_KEY } }\n",
        )
        .unwrap();
        let (ok, refusal) = destination_checks(&config, true, &mut Vec::new(), &mut None).unwrap();
        assert!(!ok);
        crate::error::assert_coded(&refusal.unwrap(), "RIVET_CONFIG_SECRET_UNSET", 1);
    }

    /// A destination that fails for good, behind a source that failed for good, is not reported as worth a retry.
    #[test]
    fn a_permanent_destination_failure_is_not_reported_as_transient() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("a_file");
        std::fs::write(&blocker, b"x").unwrap();
        let yaml = format!(
            r#"
source:
  type: postgres
  url_env: RIVET_DOCTOR_PERMANENT_DEST_UNSET_URL_ENV
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: "{}"
"#,
            blocker.join("under_a_file").display(),
        );
        let config_path = dir.path().join("rivet.yaml");
        std::fs::write(&config_path, yaml).unwrap();

        let err = doctor(
            &crate::engines::sessions(),
            config_path.to_str().unwrap(),
            true,
            &|_, _| Ok(vec![]),
        )
        .expect_err("a directory under a regular file cannot be written");
        crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);
        let config = Config::load(config_path.to_str().unwrap()).expect("the config loads");
        let (mut checks, mut transient) = (Vec::new(), None);
        let (ok, refusal) = destination_checks(&config, true, &mut checks, &mut transient).unwrap();
        assert!(
            !ok && transient.is_none() && refusal.is_none(),
            "{checks:?}"
        );
        crate::error::assert_coded(
            &doctor_failure_error(transient),
            "RIVET_CLI_PREFLIGHT_FAILED",
            1,
        );
    }

    /// A CDC health check that fails for good, behind a source that failed for good and a destination that answers, is not reported as worth a retry.
    #[test]
    fn a_permanent_cdc_health_failure_is_not_reported_as_transient() {
        let dir = tempfile::tempdir().unwrap();
        let yaml = format!(
            r#"
source:
  type: postgres
  url_env: RIVET_DOCTOR_PERMANENT_CDC_UNSET_URL_ENV
exports:
  - name: t
    table: t
    mode: cdc
    format: parquet
    cdc: {{ checkpoint: ./t.ckpt }}
    destination:
      type: local
      path: "{}"
"#,
            dir.path().join("out").display(),
        );
        let config_path = dir.path().join("rivet.yaml");
        std::fs::write(&config_path, yaml).unwrap();
        let config = Config::load(config_path.to_str().unwrap()).expect("the config loads");
        let (cdc, probe) = crate::preflight::cdc_health::collect(&config, dir.path());
        assert!(probe.is_none_or(|(_, class)| !class.is_transient()));
        assert!(
            cdc.iter().any(|c| !c.ok && c.detail.is_some()),
            "fixture: a failed CDC health check with a detail: {cdc:?}"
        );

        let err = doctor(
            &crate::engines::sessions(),
            config_path.to_str().unwrap(),
            true,
            &|_, _| Ok(vec![]),
        )
        .expect_err("the source URL is not set");
        crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);
    }

    /// A source that does not answer fails the doctor, also where the destination after it is fine.
    #[test]
    fn a_destination_that_answers_does_not_hide_a_source_that_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let yaml = format!(
            r#"
source:
  type: postgres
  url: "postgresql://u:p@127.0.0.1:1/db"
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: "{}"
"#,
            dir.path().join("out").display(),
        );
        let config_path = dir.path().join("rivet.yaml");
        std::fs::write(&config_path, yaml).unwrap();
        let refused = doctor(
            &crate::engines::sessions(),
            config_path.to_str().unwrap(),
            true,
            &|_, _| Ok(vec![]),
        );
        assert!(refused.is_err(), "nothing listens on 127.0.0.1:1");
    }
}
