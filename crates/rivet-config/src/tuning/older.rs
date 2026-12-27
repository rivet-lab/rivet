//! What the tuning keys of an older rivet mean in today's settings, and what to write in their place.

use crate::tuning::profile::{DEFAULT_BUDGET_MB, OlderEnvironment, OlderProfile, TuningConfig};

/// The batch budget the older `fast` stood for.
const FAST_BUDGET_MB: usize = 64;

/// The rows a batch of the older `safe` held.
const SAFE_ROWS: usize = 2000;

/// `set` in today's settings, and one line for every older key it or the source's `environment` still names; `limit_sized_batches` where the older batch limit was the size of a batch and not a check after it (MongoDB).
pub(crate) fn in_todays_settings(
    set: TuningConfig,
    environment: Option<OlderEnvironment>,
    limit_sized_batches: bool,
) -> (TuningConfig, Vec<String>) {
    let mut lines = Vec::new();
    let mut now = TuningConfig {
        profile: None,
        max_batch_memory_mb: None,
        on_batch_memory_exceeded: None,
        memory_threshold_mb: None,
        min_parallel: None,
        retry_backoff_ms: None,
        ..set.clone()
    };
    let rows_first = !limit_sized_batches && matches!(set.profile, Some(OlderProfile::Safe));
    if rows_first {
        lines.extend(profile_line(&mut now, set.profile, environment));
    }
    if let Some(limit) = set.max_batch_memory_mb {
        lines.push(if limit_sized_batches {
            batch_limit(&mut now, limit)
        } else {
            batch_check(&mut now, limit, stood_for_fast(set.profile, environment))
        });
    }
    if !rows_first {
        lines.extend(profile_line(&mut now, set.profile, environment));
    }
    let unread = [
        (
            set.on_batch_memory_exceeded,
            "`tuning.on_batch_memory_exceeded` is not read any more: every batch is sized by \
             `batch_size_memory_mb`; remove it",
        ),
        (
            set.memory_threshold_mb,
            "`tuning.memory_threshold_mb` is not read any more: rivet does not pause over its own \
             memory; bound it with `batch_size_memory_mb` and `parallel`",
        ),
        (
            set.min_parallel,
            "`tuning.min_parallel` is not read any more: `adaptive: true` may go down to one worker; \
             leave `adaptive` out to keep them all",
        ),
        (
            set.retry_backoff_ms,
            "`tuning.retry_backoff_ms` is not read any more: the first retry waits 2 s and each \
             further one twice as long; `max_retries` sets how many there are",
        ),
    ];
    let named = unread.iter().filter(|(key, _)| key.is_some());
    lines.extend(named.map(|(_, line)| (*line).to_string()));
    (now, lines)
}

/// Takes an older batch limit as the budget a batch is sized by, and says so.
fn batch_limit(now: &mut TuningConfig, limit: usize) -> String {
    if limit == 0 {
        return "`tuning.max_batch_memory_mb: 0` is not read any more; remove it".to_string();
    }
    let budget = now.batch_size_memory_mb.map_or(limit, |mb| mb.min(limit));
    let rows = now.batch_size.take();
    now.batch_size_memory_mb = Some(budget);
    let instead = rows.map_or(String::new(), |n| format!(" and of `batch_size: {n}`"));
    format!(
        "`tuning.max_batch_memory_mb: {limit}` is an older setting, read as \
         `batch_size_memory_mb: {budget}`; write that in place of it{instead}"
    )
}

/// Takes the rows a batch of the older `safe` held where `now` sizes no batch, and says what replaces the profile.
fn safe_line(now: &mut TuningConfig) -> String {
    let key = "`tuning.profile: safe`";
    let rest = "its other limits were `throttle_ms: 500`, `statement_timeout_s: 120`, \
                `lock_timeout_s: 10` and `max_retries: 10`, and are not read any more";
    if now.batch_size.is_some() || now.batch_size_memory_mb.is_some() {
        return format!("{key} is an older setting; remove it: {rest}");
    }
    now.batch_size = Some(SAFE_ROWS);
    format!(
        "{key} is an older setting, read as `batch_size: {SAFE_ROWS}`; write that in place of it: {rest}"
    )
}

/// Whether the older profile, or the environment that chose one, was `fast`.
fn stood_for_fast(profile: Option<OlderProfile>, environment: Option<OlderEnvironment>) -> bool {
    match profile {
        Some(profile) => matches!(profile, OlderProfile::Fast),
        None => matches!(environment, Some(OlderEnvironment::Local)),
    }
}

/// Takes an older check of a batch as its budget where it is the tighter of the two, and says so.
fn batch_check(now: &mut TuningConfig, limit: usize, fast: bool) -> String {
    let key = format!("`tuning.max_batch_memory_mb: {limit}`");
    if let Some(rows) = now.batch_size {
        return format!(
            "{key} is not read any more: `batch_size: {rows}` sizes a batch; remove it"
        );
    }
    let own = if fast {
        FAST_BUDGET_MB
    } else {
        DEFAULT_BUDGET_MB
    };
    let budget = now.batch_size_memory_mb.unwrap_or(own);
    if limit == 0 || limit >= budget {
        return format!("{key} is not read any more: a batch is sized to {budget} MB; remove it");
    }
    now.batch_size_memory_mb = Some(limit);
    format!(
        "{key} is an older setting, read as `batch_size_memory_mb: {limit}`; write that in place \
         of it"
    )
}

/// Takes the settings the older `fast` stood for where `now` names none, and says what replaces a profile.
fn profile_line(
    now: &mut TuningConfig,
    profile: Option<OlderProfile>,
    environment: Option<OlderEnvironment>,
) -> Option<String> {
    let (key, fast) = match (profile, environment) {
        (Some(OlderProfile::Fast), _) => ("`tuning.profile: fast`", true),
        (Some(OlderProfile::Balanced), _) => ("`tuning.profile: balanced`", false),
        (Some(OlderProfile::Safe), _) => return Some(safe_line(now)),
        (None, Some(OlderEnvironment::Local)) => ("`source.environment: local`", true),
        (None, Some(OlderEnvironment::Replica)) => ("`source.environment: replica`", false),
        (None, Some(OlderEnvironment::Production)) => ("`source.environment: production`", false),
        (None, None) => return None,
    };
    if !fast {
        return Some(format!(
            "{key} is not read any more: the defaults apply, without the old pause of 50 ms a \
             batch (`throttle_ms: 50`); remove it"
        ));
    }
    let mut read = Vec::new();
    if now.batch_size.is_none() && now.batch_size_memory_mb.is_none() {
        now.batch_size_memory_mb = Some(FAST_BUDGET_MB);
        read.push("`batch_size_memory_mb: 64`");
    }
    if now.statement_timeout_s.is_none() {
        now.statement_timeout_s = Some(0);
        read.push("`statement_timeout_s: 0`");
    }
    if now.lock_timeout_s.is_none() {
        now.lock_timeout_s = Some(0);
        read.push("`lock_timeout_s: 0`");
    }
    if now.max_retries.is_none() {
        now.max_retries = Some(1);
        read.push("`max_retries: 1`");
    }
    Some(match read.as_slice() {
        [] => format!("{key} is not read any more: the other settings say it all; remove it"),
        read => format!(
            "{key} is an older setting, read as {}; write that in place of it",
            read.join(", ")
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The settings and the lines `yaml` gives under `environment`.
    fn read(yaml: &str, environment: Option<OlderEnvironment>) -> (String, Vec<String>) {
        let set: TuningConfig = serde_yaml_ng::from_str(yaml).unwrap();
        let (now, lines) = in_todays_settings(set, environment, false);
        let kept = serde_json::to_value(&now).unwrap();
        let kept: serde_json::Map<_, _> = kept
            .as_object()
            .unwrap()
            .iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        (serde_json::to_string(&kept).unwrap(), lines)
    }

    #[test]
    fn todays_settings_pass_untouched_and_without_a_line() {
        let (now, lines) = read("{batch_size: 7, throttle_ms: 3}", None);
        assert_eq!(now, r#"{"batch_size":7,"throttle_ms":3}"#);
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn fast_and_a_local_source_keep_what_they_stood_for_and_yield_to_a_named_setting() {
        let fast = r#"{"batch_size_memory_mb":64,"statement_timeout_s":0,"max_retries":1,"lock_timeout_s":0}"#;
        let (now, lines) = read("{profile: fast}", None);
        assert_eq!(now, fast);
        assert!(
            lines[0].contains("`max_retries: 1`; write that"),
            "{lines:?}"
        );
        let (now, lines) = read("{}", Some(OlderEnvironment::Local));
        assert_eq!(now, fast);
        assert!(
            lines[0].starts_with("`source.environment: local`"),
            "{lines:?}"
        );
        let set = "{profile: fast, batch_size: 9, statement_timeout_s: 1, lock_timeout_s: 2, max_retries: 3}";
        let (now, lines) = read(set, None);
        assert_eq!(
            now,
            r#"{"batch_size":9,"statement_timeout_s":1,"max_retries":3,"lock_timeout_s":2}"#
        );
        assert!(lines[0].contains("remove it"), "{lines:?}");
    }

    #[test]
    fn the_other_profiles_and_environments_take_the_defaults() {
        for (set, environment, key) in [
            (
                "{profile: balanced}",
                Some(OlderEnvironment::Local),
                "`tuning.profile: balanced`",
            ),
            (
                "{}",
                Some(OlderEnvironment::Replica),
                "`source.environment: replica`",
            ),
            (
                "{}",
                Some(OlderEnvironment::Production),
                "`source.environment: production`",
            ),
        ] {
            let (now, lines) = read(set, environment);
            assert_eq!(now, "{}", "{key}");
            assert!(lines.len() == 1 && lines[0].starts_with(key), "{lines:?}");
        }
    }

    #[test]
    fn safe_keeps_the_rows_of_its_batches_and_yields_to_a_named_size() {
        for (set, now_holds, first) in [
            (
                "{profile: safe}",
                r#"{"batch_size":2000}"#,
                "read as `batch_size: 2000`",
            ),
            (
                "{profile: safe, max_batch_memory_mb: 16}",
                r#"{"batch_size":2000}"#,
                "read as `batch_size: 2000`",
            ),
            (
                "{profile: safe, batch_size: 9}",
                r#"{"batch_size":9}"#,
                "remove it",
            ),
            (
                "{profile: safe, batch_size_memory_mb: 8}",
                r#"{"batch_size_memory_mb":8}"#,
                "remove it",
            ),
        ] {
            let (now, lines) = read(set, Some(OlderEnvironment::Local));
            assert_eq!(now, now_holds, "{set}");
            assert!(lines[0].contains(first), "{lines:?}");
        }
        let set = "{profile: safe, max_batch_memory_mb: 16}";
        let set: TuningConfig = serde_yaml_ng::from_str(set).unwrap();
        let (now, _) = in_todays_settings(set, None, true);
        assert_eq!((now.batch_size_memory_mb, now.batch_size), (Some(16), None));
    }

    #[test]
    fn an_older_batch_check_only_tightens_the_budget() {
        for (set, now_holds, says) in [
            (
                "{max_batch_memory_mb: 16}",
                r#"{"batch_size_memory_mb":16}"#,
                "read as",
            ),
            ("{max_batch_memory_mb: 256}", "{}", "sized to 32 MB"),
            ("{max_batch_memory_mb: 0}", "{}", "sized to 32 MB"),
            (
                "{max_batch_memory_mb: 16, batch_size_memory_mb: 8}",
                r#"{"batch_size_memory_mb":8}"#,
                "sized to 8 MB",
            ),
            (
                "{max_batch_memory_mb: 16, batch_size_memory_mb: 80}",
                r#"{"batch_size_memory_mb":16}"#,
                "read as",
            ),
            (
                "{max_batch_memory_mb: 64, batch_size: 500}",
                r#"{"batch_size":500}"#,
                "`batch_size: 500` sizes a batch",
            ),
        ] {
            let (now, lines) = read(set, None);
            assert_eq!(now, now_holds, "{set}");
            assert!(lines.len() == 1 && lines[0].contains(says), "{lines:?}");
        }
        for (limit, budget) in [(48, 48), (64, 64), (256, 64)] {
            let set = format!("{{profile: fast, max_batch_memory_mb: {limit}}}");
            let (now, _) = read(&set, None);
            assert!(
                now.contains(&format!(r#""batch_size_memory_mb":{budget},"#)),
                "{now}"
            );
        }
    }

    #[test]
    fn an_older_limit_that_sized_a_batch_becomes_the_budget() {
        for (set, budget, instead) in [
            ("{max_batch_memory_mb: 256}", 256, "in place of it"),
            (
                "{max_batch_memory_mb: 16, batch_size: 500}",
                16,
                "in place of it and of `batch_size: 500`",
            ),
        ] {
            let set: TuningConfig = serde_yaml_ng::from_str(set).unwrap();
            let (now, lines) = in_todays_settings(set, None, true);
            assert_eq!(
                (now.batch_size_memory_mb, now.batch_size),
                (Some(budget), None)
            );
            assert!(lines[0].ends_with(instead), "{lines:?}");
        }
        let set: TuningConfig = serde_yaml_ng::from_str("{max_batch_memory_mb: 0}").unwrap();
        let (now, lines) = in_todays_settings(set, None, true);
        assert_eq!(now.batch_size_memory_mb, None);
        assert!(lines[0].contains("remove it"), "{lines:?}");
    }

    #[test]
    fn each_key_that_is_not_read_gets_its_own_line() {
        let set = "{on_batch_memory_exceeded: fail, memory_threshold_mb: 1, min_parallel: 2, retry_backoff_ms: 3}";
        let (now, lines) = read(set, None);
        assert_eq!(now, "{}");
        let keys = [
            "on_batch_memory_exceeded",
            "memory_threshold_mb",
            "min_parallel",
            "retry_backoff_ms",
        ];
        assert_eq!(lines.len(), keys.len());
        for (line, key) in lines.iter().zip(keys) {
            assert!(line.starts_with(&format!("`tuning.{key}`")), "{line}");
        }
    }
}
