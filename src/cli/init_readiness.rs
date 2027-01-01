//! Whether `rivet run` takes the config `rivet init` wrote, asked by the functions the run refuses by.

use crate::config::{Config, ExportConfig, ExportMode};
use crate::pipeline::cdc_admission::{Stream, refuse_a_first_open};
use crate::pipeline::sessions::RunSessions;

/// The stderr warning for a scaffold at `config_path` that `rivet run` would refuse today, in the words of that refusal; `None` when nothing it asks the source is refused.
pub(super) fn notice(text: &str, source_url: &str, config_path: &str) -> Option<String> {
    let refused = match Config::from_yaml(text) {
        Ok(config) => refused_streams(&config, source_url, config_path),
        Err(invalid) => vec![(String::new(), invalid)],
    };
    let silent = seeded!("init-silent-on-an-unready-source", true, false);
    let (_, first) = refused.first().filter(|_| !silent)?;
    let others: Vec<&str> = refused.iter().skip(1).map(|(e, _)| e.as_str()).collect();
    let others = match others.as_slice() {
        [] => String::new(),
        names => format!("\nAlso refused: {}.", names.join(", ")),
    };
    Some(format!(
        "\nrivet: warning: `rivet run` refuses this config until this is changed: {}{others}\n\
         `rivet check -c {config_path}` tells when nothing is left.",
        crate::redact::redact_error(first)
    ))
}

/// The CDC exports of `config` whose first run the source at `source_url` refuses, each with its refusal.
fn refused_streams(
    config: &Config,
    source_url: &str,
    config_path: &str,
) -> Vec<(String, anyhow::Error)> {
    let assembly = crate::targets::ASSEMBLY;
    let sessions = RunSessions::of_questions(assembly);
    let asked = questions(&config.exports);
    asked
        .iter()
        .filter_map(|export| {
            let stream = Stream::alone(assembly, config, export, config_path);
            let refused = refuse_a_first_open(stream.over(&sessions).at(source_url)).err()?;
            Some((export.name.clone(), refused))
        })
        .collect()
}

/// The CDC exports of a scaffold with the tables of all that read one capture instance, slot and publication, or none, put into one: each costs the source its questions anew.
fn questions(exports: &[ExportConfig]) -> Vec<ExportConfig> {
    let read_from = |e: &ExportConfig| {
        let cdc = e.cdc.as_ref();
        cdc.map(|c| {
            (
                c.capture_instance.clone(),
                c.slot.clone(),
                c.publication.clone(),
            )
        })
    };
    let mut asked: Vec<ExportConfig> = Vec::new();
    for export in exports.iter().filter(|e| e.mode == ExportMode::Cdc) {
        let tables = export.tables.iter().flatten().chain(&export.table).cloned();
        match asked.iter_mut().find(|a| read_from(a) == read_from(export)) {
            Some(one) => one.tables.get_or_insert_default().extend(tables),
            None => asked.push(ExportConfig {
                tables: Some(tables.collect()),
                table: None,
                ..export.clone()
            }),
        }
    }
    asked
}

#[cfg(test)]
mod tests {
    use crate::cli::init_readiness::{notice, questions};
    use crate::config::Config;

    /// Streams of one capture instance are one question over all their tables, another instance is its own, and a batch export is none.
    #[test]
    fn streams_that_share_their_answer_are_asked_about_once() {
        let export = |name: &str, rest: &str| {
            format!(
                "  - {{ name: {name}, table: dbo.{name}, format: parquet, {rest}, \
                 destination: {{ type: local, path: ./{name} }} }}\n"
            )
        };
        let cdc = |ci: &str| {
            format!("mode: cdc, cdc: {{ checkpoint: ./c{ci}, capture_instance: dbo_{ci} }}")
        };
        let asked = |engine: &str, exports: &[String]| -> Vec<Vec<String>> {
            let head = format!("source: {{ type: {engine}, url_env: U }}\nexports:\n");
            let config = Config::from_yaml(&(head + &exports.concat())).expect("a config");
            let asked = questions(&config.exports);
            assert!(asked.iter().all(|e| e.table.is_none()));
            asked.into_iter().filter_map(|e| e.tables).collect()
        };
        let batch = export("c", "mode: full");
        let two = [export("a", &cdc("a")), export("b", &cdc("b")), batch];
        assert_eq!(asked("mssql", &two), [["dbo.a"], ["dbo.b"]]);
        let plain = |t: &str| export(t, &format!("mode: cdc, cdc: {{ checkpoint: ./{t}.ckpt }}"));
        assert_eq!(
            asked("mongo", &[plain("a"), plain("b")]),
            [["dbo.a", "dbo.b"]]
        );
        let slot = |t: &str| {
            let cdc = format!("mode: cdc, cdc: {{ checkpoint: ./{t}.ckpt, slot: rivet_{t} }}");
            export(t, &cdc)
        };
        assert_eq!(
            asked("postgres", &[slot("a"), slot("b")]),
            [["dbo.a"], ["dbo.b"]]
        );
    }

    /// A scaffold the config rules refuse is told at once, and of several refused streams the first is told whole and the rest by name.
    #[test]
    fn a_refused_scaffold_is_told_with_every_stream_it_stops() {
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
        assert!(told.contains("Also refused: b_cdc."), "{told}");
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
