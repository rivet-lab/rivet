//! The engine capability seam: each capability is one total `match` over `SourceType`, read by config check, init, plan, run and load.

use super::ExportMode;
use crate::engine::SourceType;
use crate::error::{Code, codes};

/// What an engine can be asked to do; a variant added without an answer below fails to compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Capability {
    Mode(ExportMode),
    RangeSplit,
    CdcLoad,
    ContinuousCdc,
    CdcResumeWithoutCheckpoint,
    BaselineWithoutCheckpoint,
    CdcPublication,
    CdcMultiTable,
}

/// An engine's stop for one capability: its code and the engine-specific reason, without the export it is raised on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: Code,
    pub(crate) why: String,
}

/// What an engine answers for one capability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Answer {
    Supported,
    Refused(Refusal),
}

impl Refusal {
    fn new(code: Code, why: impl Into<String>) -> Self {
        Self {
            code,
            why: why.into(),
        }
    }

    /// The same refusal with `lead` before its reason.
    pub(crate) fn prefixed(self, lead: &str) -> Self {
        Self {
            code: self.code,
            why: format!("{lead}{}", self.why),
        }
    }

    /// The coded stop carrying the reason as written.
    pub(crate) fn raise(&self) -> anyhow::Error {
        crate::error::coded(self.code, self.why.clone())
    }

    /// The coded stop on export `name`, the reason after `export '<name>': `.
    pub(crate) fn raise_in_export(&self, name: &str) -> anyhow::Error {
        crate::error::coded(self.code, format!("export '{name}': {}", self.why))
    }
}

impl Answer {
    /// The refusal, or `None` when the engine supports the capability.
    pub(crate) fn refusal(self) -> Option<Refusal> {
        match self {
            Self::Supported => None,
            Self::Refused(r) => Some(r),
        }
    }
}

impl Capability {
    const STANDALONE: [Capability; 7] = {
        const fn slot(c: Capability) -> Option<usize> {
            match c {
                Capability::Mode(_) => None,
                Capability::RangeSplit => Some(0),
                Capability::CdcLoad => Some(1),
                Capability::ContinuousCdc => Some(2),
                Capability::CdcResumeWithoutCheckpoint => Some(3),
                Capability::BaselineWithoutCheckpoint => Some(4),
                Capability::CdcPublication => Some(5),
                Capability::CdcMultiTable => Some(6),
            }
        }
        let all = [
            Capability::RangeSplit,
            Capability::CdcLoad,
            Capability::ContinuousCdc,
            Capability::CdcResumeWithoutCheckpoint,
            Capability::BaselineWithoutCheckpoint,
            Capability::CdcPublication,
            Capability::CdcMultiTable,
        ];
        let mut i = 0;
        while i < all.len() {
            match slot(all[i]) {
                Some(s) => assert!(s == i),
                None => panic!("a mode is not a standalone capability"),
            }
            i += 1;
        }
        all
    };

    /// The capability's spelling in the docs matrices' `needs:` key and in the cell ledger.
    pub(crate) fn id(self) -> String {
        match self {
            Capability::Mode(mode) => format!("mode_{}", mode.as_str()),
            Capability::RangeSplit => "range_split".into(),
            Capability::CdcLoad => "cdc_load".into(),
            Capability::ContinuousCdc => "continuous_cdc".into(),
            Capability::CdcResumeWithoutCheckpoint => "cdc_resume_without_checkpoint".into(),
            Capability::BaselineWithoutCheckpoint => "baseline_without_checkpoint".into(),
            Capability::CdcPublication => "cdc_publication".into(),
            Capability::CdcMultiTable => "cdc_multi_table".into(),
        }
    }

    /// Every capability once: each export mode, then each standalone one.
    pub(crate) fn every() -> Vec<Capability> {
        ExportMode::ALL
            .into_iter()
            .map(Capability::Mode)
            .chain(Self::STANDALONE)
            .collect()
    }
}

impl SourceType {
    /// This engine's answer for `capability`.
    pub(crate) fn answer(self, capability: Capability) -> Answer {
        match capability {
            Capability::Mode(mode) => self.mode_answer(mode.as_str(), Some(mode)),
            Capability::RangeSplit => self.range_split(),
            Capability::CdcLoad => self.cdc_load(),
            Capability::ContinuousCdc => self.continuous_cdc(),
            Capability::CdcResumeWithoutCheckpoint => self.cdc_resume_without_checkpoint(),
            Capability::BaselineWithoutCheckpoint => self.baseline_without_checkpoint(),
            Capability::CdcPublication => self.cdc_publication(),
            Capability::CdcMultiTable => self.cdc_multi_table(),
        }
    }

    /// This engine's refusal of `capability`, or `None` when it supports it.
    pub(crate) fn refusal(self, capability: Capability) -> Option<Refusal> {
        self.answer(capability).refusal()
    }

    /// The coded stop for a capability this engine refuses; an engine that supports it is a bug at the caller.
    pub(crate) fn refusal_error(self, capability: Capability) -> anyhow::Error {
        match self.refusal(capability) {
            Some(r) => r.raise(),
            None => crate::error::coded(
                codes::INTERNAL_LOAD_INVARIANT,
                format!("{self:?} supports {capability:?} but a caller raised its refusal"),
            ),
        }
    }

    /// The refusal for a `mode:` spelling read from text: a spelling no mode has is refused by a non-SQL engine, left to later checks on a SQL one.
    pub(crate) fn mode_label_refusal(self, label: &str) -> Option<Refusal> {
        match ExportMode::from_label(label) {
            Some(mode) => self.refusal(Capability::Mode(mode)),
            None => self.mode_answer(label, None).refusal(),
        }
    }

    /// A mode asked for as `got`: `mode` is the known mode, `None` for a spelling no mode has.
    fn mode_answer(self, got: &str, mode: Option<ExportMode>) -> Answer {
        let document_store_refuses = || {
            Answer::Refused(Refusal::new(
                codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                format!(
                    "source type '{self:?}' supports `mode: full` (batch) and `mode: cdc` (change \
                     streams) (got `mode: {got}`). MongoDB has no SQL, so chunked / incremental / \
                     keyset / time-window are not available; every document exports as `_id` + a \
                     `document` JSON column."
                ),
            ))
        };
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                Answer::Supported
            }
            SourceType::Mongo => match mode {
                Some(ExportMode::Full | ExportMode::Cdc) => Answer::Supported,
                Some(ExportMode::Incremental | ExportMode::Chunked | ExportMode::TimeWindow)
                | None => document_store_refuses(),
            },
        }
    }

    /// Whether an export can be range-split into `WHERE key > lo AND key <= hi` sub-exports.
    fn range_split(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                Answer::Supported
            }
            SourceType::Mongo => Answer::Refused(Refusal::new(
                codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                "this engine has no inline SQL range literal to split an export on",
            )),
        }
    }

    /// Whether a CDC stream from this engine can load into a warehouse.
    fn cdc_load(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Oracle => Answer::Refused(Refusal::new(
                codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                "loading an Oracle CDC stream is not supported yet: the Oracle CDC preview \
                 captures to files only (ADR-0037); load its parts with your own tooling",
            )),
        }
    }

    /// Whether the CDC stream may run until stopped (`until_current: false`).
    fn continuous_cdc(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Oracle => Answer::Refused(Refusal::new(
                codes::CONFIG_CDC_CONTINUOUS_UNSUPPORTED,
                "Oracle CDC is always a bounded drain to the SCN current at open, so \
                 `until_current: false` (`rivet cdc --stream`) would still exit on catch-up — \
                 omit it (or set `until_current: true`) and run on a schedule",
            )),
        }
    }

    /// Whether a `mode: cdc` export may omit `cdc.checkpoint:` (the engine keeps a resume anchor of its own).
    fn cdc_resume_without_checkpoint(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mssql => Answer::Supported,
            SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Refused(Refusal::new(
                    codes::CONFIG_MODE_SETTING_INVALID,
                    "this engine has no server-side resume anchor, so without the checkpoint file \
                     each run re-anchors at the current position and silently loses every change \
                     between runs.",
                ))
            }
        }
    }

    /// Whether a CDC baseline (`cdc.initial` / `cdc.backfill`) may omit `cdc.checkpoint:`.
    fn baseline_without_checkpoint(self) -> Answer {
        match self {
            SourceType::Postgres => Answer::Supported,
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Refused(Refusal::new(
                    codes::CONFIG_MODE_SETTING_INVALID,
                    "this engine has no server-side anchor, so the checkpoint file is the anchor: \
                     the baseline is only safe because the anchor precedes it, and without it \
                     each run re-anchors at the current log position and silently skips every \
                     change since the last one",
                ))
            }
        }
    }

    /// Whether `cdc.publication` means anything on this engine.
    fn cdc_publication(self) -> Answer {
        match self {
            SourceType::Postgres => Answer::Supported,
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Refused(Refusal::new(
                    codes::CONFIG_CDC_SHAPE_INVALID,
                    "`cdc.publication` names a PostgreSQL publication, and this source is not \
                     PostgreSQL — remove the key",
                ))
            }
        }
    }

    /// Whether one `mode: cdc` export may list several `tables:`.
    fn cdc_multi_table(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Mssql => Answer::Refused(Refusal::new(
                codes::CONFIG_CDC_SHAPE_INVALID,
                "`tables:` is not yet supported for SQL Server — its capture instances are \
                 per-table; use one cdc export per table (capture_instance each)",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A document store runs only `full` and `cdc`; every other engine runs every mode.
    #[test]
    fn a_document_store_supports_only_full_and_cdc() {
        for mode in ExportMode::ALL {
            let mongo = SourceType::Mongo.refusal(Capability::Mode(mode));
            assert_eq!(
                mongo.is_none(),
                matches!(mode, ExportMode::Full | ExportMode::Cdc),
                "{mode:?}"
            );
            for engine in SourceType::ALL.into_iter().filter(|e| e.is_sql()) {
                assert_eq!(
                    engine.refusal(Capability::Mode(mode)),
                    None,
                    "{engine:?} {mode:?}"
                );
            }
        }
    }

    /// The mode refusal names the engine, the modes it supports and the mode asked for.
    #[test]
    fn a_mode_refusal_names_what_the_engine_supports() {
        let chunked = SourceType::Mongo
            .refusal(Capability::Mode(ExportMode::Chunked))
            .expect("Mongo refuses chunked");
        assert_eq!(chunked.code, codes::CONFIG_SOURCE_MODE_UNSUPPORTED);
        assert_eq!(
            chunked.why,
            "source type 'Mongo' supports `mode: full` (batch) and `mode: cdc` (change streams) \
             (got `mode: chunked`). MongoDB has no SQL, so chunked / incremental / keyset / \
             time-window are not available; every document exports as `_id` + a `document` \
             JSON column."
        );
        assert_eq!(
            SourceType::Mongo.mode_label_refusal("chunked"),
            Some(chunked)
        );
        assert_eq!(SourceType::Mongo.mode_label_refusal("full"), None);
        assert!(
            SourceType::Mongo
                .mode_label_refusal("bogus")
                .is_some_and(|r| r.why.contains("(got `mode: bogus`)"))
        );
        assert_eq!(SourceType::Postgres.mode_label_refusal("bogus"), None);
    }

    /// Each standalone capability is refused by exactly the engines the product has always refused it on.
    #[test]
    fn each_standalone_capability_is_refused_by_exactly_its_engines() {
        use SourceType::{Mongo, Mssql, Mysql, Oracle, Postgres};
        let refused_by = |c: Capability| {
            SourceType::ALL
                .into_iter()
                .filter(|e| e.refusal(c).is_some())
                .collect::<Vec<_>>()
        };
        assert_eq!(refused_by(Capability::RangeSplit), vec![Mongo]);
        assert_eq!(refused_by(Capability::CdcLoad), vec![Oracle]);
        assert_eq!(refused_by(Capability::ContinuousCdc), vec![Oracle]);
        assert_eq!(
            refused_by(Capability::CdcResumeWithoutCheckpoint),
            vec![Mysql, Oracle, Mongo]
        );
        assert_eq!(
            refused_by(Capability::BaselineWithoutCheckpoint),
            vec![Mysql, Mssql, Oracle, Mongo]
        );
        assert_eq!(
            refused_by(Capability::CdcPublication),
            vec![Mysql, Mssql, Oracle, Mongo]
        );
        assert_eq!(refused_by(Capability::CdcMultiTable), vec![Mssql]);
        assert!(!refused_by(Capability::CdcLoad).contains(&Postgres));
    }

    /// The registry lists every mode and every standalone capability once.
    #[test]
    fn every_capability_is_listed_once() {
        let all = Capability::every();
        assert_eq!(
            all.len(),
            ExportMode::ALL.len() + Capability::STANDALONE.len()
        );
        for (i, a) in all.iter().enumerate() {
            assert!(!all[i + 1..].contains(a), "{a:?} listed twice");
        }
    }

    /// A caller that raises a refusal the engine does not hold gets an internal stop, not a silent pass.
    #[test]
    fn raising_a_supported_capability_is_an_internal_stop() {
        let err = SourceType::Postgres.refusal_error(Capability::CdcLoad);
        crate::error::assert_coded(&err, "RIVET_INTERNAL_LOAD_INVARIANT", 6);
    }
}
