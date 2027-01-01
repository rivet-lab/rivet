//! Whether `rivet run` takes the config `rivet init` wrote, asked by the functions the run refuses by.

use crate::config::{Config, ExportMode};
use crate::pipeline::cdc_admission::{Stream, first_opens, refuse_a_first_open};
use crate::pipeline::sessions::RunSessions;

/// The stderr warning for a scaffold at `config_path` that `rivet run` would refuse today, in the words of its first refusal; `None` when nothing it asks the source is refused.
pub(super) fn notice(text: &str, source_url: &str, config_path: &str) -> Option<String> {
    let refused = Config::from_yaml(text)
        .and_then(|config| refuse_the_streams(&config, source_url, config_path));
    let first = match seeded!("init-silent-on-an-unready-source", Ok(()), refused) {
        Ok(()) => return None,
        Err(first) => first,
    };
    Some(format!(
        "\nrivet: warning: `rivet run` refuses this config until this is changed: {}\n\
         `rivet check -c {config_path}` tells when nothing is left.",
        crate::redact::redact_error(&first)
    ))
}

/// Refuse the first CDC export of `config` whose first run the source at `source_url` refuses.
fn refuse_the_streams(
    config: &Config,
    source_url: &str,
    config_path: &str,
) -> crate::error::Result<()> {
    let Some(any) = config.exports.iter().find(|e| e.mode == ExportMode::Cdc) else {
        return Ok(());
    };
    let assembly = crate::targets::ASSEMBLY;
    let sessions = RunSessions::of_questions(assembly);
    let stream = |export| {
        let alone = Stream::alone(assembly, config, export, config_path);
        alone.over(&sessions).at(source_url)
    };
    first_opens(stream(any))?
        .iter()
        .try_for_each(|export| refuse_a_first_open(stream(export)))
}

#[cfg(test)]
mod tests {
    use crate::cli::init_readiness::notice;
    use crate::config::Config;
    use crate::pipeline::cdc_admission::{Stream, first_opens};

    /// Streams an engine tells nothing apart of are one question over all their tables, those it gets no answer about are their own, and a batch export is none.
    #[test]
    fn streams_that_share_their_answer_are_asked_about_once() {
        let asked = |engine: &str, url: &str, cdc: fn(&str) -> String| -> Vec<Vec<String>> {
            let export = |t: &str, rest: &str| {
                format!(
                    "  - {{ name: {t}, table: dbo.{t}, format: parquet, {rest}, \
                     destination: {{ type: local, path: ./{t} }} }}\n"
                )
            };
            let stream = |t| {
                export(
                    t,
                    &format!("mode: cdc, cdc: {{ checkpoint: ./{t}.c{} }}", cdc(t)),
                )
            };
            let head = format!("source: {{ type: {engine}, url_env: U }}\nexports:\n");
            let text =
                head + &stream("a") + &export("b", "mode: full") + &stream("c") + &stream("d");
            let config = Config::from_yaml(&text).expect("a config");
            let first = &config.exports[0];
            let of = Stream::alone(crate::targets::ASSEMBLY, &config, first, "rivet.yaml").at(url);
            let asked = first_opens(of).expect("streams");
            assert!(
                asked
                    .iter()
                    .all(|e| e.table.is_none() || e.tables.is_none())
            );
            let tables = |e: crate::config::ExportConfig| e.tables.or(e.table.map(|t| vec![t]));
            asked.into_iter().filter_map(tables).collect()
        };
        let none = |_: &str| String::new();
        let together = [["dbo.a", "dbo.c", "dbo.d"]];
        let server = |t: &str| format!(", server_id: {}", t.bytes().map(u32::from).sum::<u32>());
        let mongo = "mongodb://127.0.0.1:1/d?serverSelectionTimeoutMS=300";
        let of_each: [(&str, &str, fn(&str) -> String); 3] = [
            ("mongo", mongo, none),
            ("mysql", "mysql://u:p@127.0.0.1:1/d", server),
            ("oracle", "oracle://u:p@127.0.0.1:1/d", none),
        ];
        for (engine, url, cdc) in of_each {
            assert_eq!(asked(engine, url, cdc), together, "{engine}");
        }
        let instance = |t: &str| format!(", capture_instance: dbo_{t}");
        let apart = [["dbo.a"], ["dbo.c"], ["dbo.d"]];
        assert_eq!(
            asked("mssql", "sqlserver://u:p@127.0.0.1:1/d", instance),
            apart
        );
        let one = "source: { type: mssql, url_env: U }\nexports:\n  - { name: a, table: dbo.a, \
                   format: parquet, mode: cdc, cdc: { checkpoint: ./c, capture_instance: dbo_a }, \
                   destination: { type: local, path: ./a } }\n";
        let config = Config::from_yaml(one).expect("a config");
        let of = Stream::alone(
            crate::targets::ASSEMBLY,
            &config,
            &config.exports[0],
            "rivet.yaml",
        );
        let lone = first_opens(of.at("sqlserver://u:p@127.0.0.1:1/d")).expect("a stream");
        assert!(
            lone.iter().all(|e| e.table.is_none()),
            "nothing is asked over one stream"
        );
        let slot = |t: &str| format!(", slot: rivet_{t}");
        assert_eq!(
            asked("postgres", "postgresql://u:p@127.0.0.1:1/d", slot),
            apart
        );
    }

    /// A scaffold the config rules refuse is told at once, and of several refused streams the first is told.
    #[test]
    fn a_refused_scaffold_is_told_by_its_first_refusal() {
        let sink = "destination: { type: local, path: ./out }";
        let twins = format!(
            "source: {{ type: mysql, url_env: U }}\nexports:\n  - {{ name: all, tables: [Orders, orders], \
             mode: cdc, format: parquet, cdc: {{ checkpoint: ./c }}, {sink} }}\n"
        );
        let told = notice(&twins, "mysql://u:p@127.0.0.1:1/d", "rivet.yaml").expect("a warning");
        assert!(told.contains("letter case"), "{told}");
        let stream = |t: &str| {
            format!(
                "  - {{ name: {t}_cdc, table: dbo.{t}, mode: cdc, format: parquet, \
                 cdc: {{ checkpoint: ./{t}, capture_instance: dbo_{t} }}, {sink} }}\n"
            )
        };
        let two = [
            "source: { type: mssql, url_env: U }\nexports:\n",
            &stream("a"),
            &stream("b"),
        ];
        let told = notice(
            &two.concat(),
            "sqlserver://u:sesame@127.0.0.1:1/d",
            "x/rivet.yaml",
        )
        .expect("a warning");
        assert!(told.contains("rivet check -c x/rivet.yaml"), "{told}");
        assert!(!told.contains("sesame"), "{told}");
        assert!(told.contains("127.0.0.1:1"), "{told}");
        let batch = format!(
            "source: {{ type: mysql, url_env: U }}\nexports:\n  - {{ name: a, table: a, mode: full, \
             format: parquet, {sink} }}\n"
        );
        assert_eq!(
            notice(&batch, "mysql://u:p@127.0.0.1:1/d", "rivet.yaml"),
            None
        );
    }
}
