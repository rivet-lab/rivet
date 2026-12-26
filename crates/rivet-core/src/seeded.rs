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
    let _ = std::fs::remove_file(&shared);
    out
}

/// `seeded_resolver_text_arm!(text)` is true only in a seeded build whose active defect reads a failed host out of `text`.
macro_rules! seeded_resolver_text_arm {
    ($text:expr) => {
        $crate::seeded::resolver_text_arm($text)
    };
}

/// The seeded defects that read a failed host name out of any error's text: the bare token `dns`, or a resolver's phrase.
#[cfg(feature = "seeded")]
pub(crate) fn resolver_text_arm(text: &str) -> bool {
    seeded!("retry-dns-bare-substring", text.contains("dns"), false)
        || seeded!(
            "retry-resolver-phrase-in-text-arm",
            crate::error::names_unresolved_host(text),
            false
        )
}

/// The text arm reads no failed host name, so only the seeded build above does.
#[cfg(not(feature = "seeded"))]
pub(crate) fn resolver_text_arm(_text: &str) -> bool {
    false
}
