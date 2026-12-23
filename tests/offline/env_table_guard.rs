//! docs/reference/environment.md is rendered from `EnvVar::ALL` (crates/rivet-env/src/host_env.rs).

use rivet_env::facade::host_env::EnvVar;

/// The variable that makes `the_env_table_is_rendered_from_env_var_all` rewrite the page.
const WRITE_ENV: &str = "RIVET_ENV_TABLE_WRITE";

/// The page, relative to the repo root.
const PAGE: &str = "docs/reference/environment.md";

/// The page: one row per `EnvVar`, in declaration order.
fn render() -> String {
    let rows: String = EnvVar::ALL
        .iter()
        .map(|v| {
            format!(
                "| `{}` | {} |\n",
                v.name(),
                v.doc().trim().replace('|', "\\|")
            )
        })
        .collect();
    format!(
        "# Environment variables\n\n\
         <!-- Generated from `EnvVar::ALL` in crates/rivet-env/src/host_env.rs; do not edit. \
         Regenerate: {WRITE_ENV}=1 cargo test --test offline_suite env_table -->\n\n\
         Every variable rivet reads by a fixed name. A config can also name its own \
         variables (`url_env`, `password_env`, `${{VAR}}` placeholders), which are read as named.\n\n\
         | Variable | Meaning |\n|---|---|\n{rows}"
    )
}

#[test]
fn the_env_table_is_rendered_from_env_var_all() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(PAGE);
    let want = render();
    if std::env::var(WRITE_ENV).as_deref() == Ok("1") {
        std::fs::write(&path, &want).expect("write the env table");
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        have == want,
        "{PAGE} is not the table EnvVar::ALL renders; run {WRITE_ENV}=1 cargo test --test offline_suite env_table and commit it"
    );
}
