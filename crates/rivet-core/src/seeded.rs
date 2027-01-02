//! Seeded-defect switches for the recall gate: one build holds every defect, `RIVET_SEED` names the active one.

#[cfg(feature = "seeded")]
pub fn on(name: &str) -> bool {
    static ACTIVE: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    ACTIVE
        .get_or_init(|| {
            crate::host_env::EnvVar::Seed
                .var()
                .map(|v| v.split(',').map(str::to_owned).collect())
                .unwrap_or_default()
        })
        .iter()
        .any(|n| n == name)
}

/// `seeded!(name, defect, good)` is `good` unless the `seeded` feature is on and `RIVET_SEED` names `name`.
#[cfg(feature = "seeded")]
#[macro_export]
macro_rules! seeded {
    ($name:literal, $bad:expr, $good:expr) => {
        if $crate::facade::seeded::on($name) {
            $bad
        } else {
            $good
        }
    };
}

#[cfg(not(feature = "seeded"))]
#[macro_export]
macro_rules! seeded {
    ($name:literal, $bad:expr, $good:expr) => {
        ::std::convert::identity($good)
    };
}

/// The seeded defect of a stop raised without a code.
#[cfg(feature = "seeded")]
pub fn uncoded(text: impl Into<String>) -> anyhow::Error {
    anyhow::Error::msg(text.into())
}

/// The seeded defect: the unscaled value as an f64 would carry it, refused past 2^53 as the driver's f64 money was.
#[cfg(feature = "seeded")]
pub fn money_through_f64(value: i128, scale: u8) -> anyhow::Result<i128> {
    if value.unsigned_abs() >= 9_007_199_254_740_992 {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "seeded: a money value past 2^53 scaled units was rounded by an f64 (scale {scale})"
        );
    }
    Ok(value)
}

/// The seeded defect: the doctor probe is staged at one path shared by every process, and removed once written.
#[cfg(feature = "seeded")]
pub fn through_shared_probe<T>(
    probe_key: &str,
    write: impl FnOnce(&std::path::Path) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let shared = std::env::temp_dir().join(probe_key);
    std::fs::write(&shared, b"ok").map_err(anyhow::Error::uncoded)?;
    let out = write(&shared);
    crate::error::best_effort("removing the shared probe", std::fs::remove_file(&shared));
    out
}

/// `seeded_words_say_retry!(err)` is true only in a seeded build whose active defect decides the retry by the words of `err`.
macro_rules! seeded_words_say_retry {
    ($err:expr) => {
        $crate::seeded::words_say_retry($err)
    };
}

/// The seeded defects that read a retry out of an error's text: a bare `dns`, a resolver's phrase, or any network, lock or timeout word.
#[cfg(feature = "seeded")]
pub(crate) fn words_say_retry(err: &anyhow::Error) -> bool {
    let text = format!("{err:#}").to_lowercase();
    let any = |words: &[&str]| says_any(&text, words);
    let network = [
        "dns",
        "timeout",
        "timed out",
        "deadlock",
        "connection reset",
    ];
    seeded!("retry-dns-bare-substring", any(&["dns"]), false)
        || seeded!(
            "retry-resolver-phrase-in-text-arm",
            names_unresolved_host(&text),
            false
        )
        || seeded!("io-error-classified-by-its-path-text", any(&network), false)
        || seeded!("missing-container-retried-as-timeout", any(&network), false)
        || seeded!("stop-class", any(&network), false)
        || seeded!("stop-class-number", any(&network), false)
}

/// The seeded defects read an unresolved host by any resolver's words.
#[cfg(feature = "seeded")]
pub(crate) fn names_unresolved_host(text: &str) -> bool {
    says_any(
        text,
        &[
            "failed to lookup address",
            "nodename nor servname",
            "name or service not known",
            "no such host",
            "name resolution",
            "dns error",
        ],
    )
}

/// Whether `text` holds one of `words`.
#[cfg(feature = "seeded")]
fn says_any(text: &str, words: &[&str]) -> bool {
    words.iter().any(|w| text.contains(w))
}

/// No words decide a retry; only the seeded build above reads any.
#[cfg(not(feature = "seeded"))]
pub(crate) fn words_say_retry(_err: &anyhow::Error) -> bool {
    false
}
