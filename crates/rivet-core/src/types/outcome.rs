//! What each warehouse target makes of a column as its mapper delivers it (ADR-0038).

use serde::Serialize;

use crate::types::target::{ExportTarget, TargetColumnSpec, TargetInput, TargetStatus};
use crate::types::{Delivery, TextForm, TypeMapping};

/// The closed outcome of one column, as one source engine's mapper delivers it, in one target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "outcome", content = "form")]
pub enum TargetOutcome {
    /// A native column the target holds as delivered, read the same by a bare autoload.
    Exact,
    /// A native column a bare autoload reads as another type; `rivet load` declares the native one.
    Declared,
    /// A native column the target holds under a caveat the resolver names.
    Caveat,
    /// A canonical text column in this form, landing as the target's text type.
    Text(TextForm),
    /// `rivet load` refuses the column.
    Refused,
}

impl TargetOutcome {
    /// The outcome of a column delivered as `delivery` whose target resolution is `spec`.
    pub fn of(delivery: Delivery, spec: &TargetColumnSpec) -> Self {
        match (delivery, spec.status) {
            (_, TargetStatus::Fail) => Self::Refused,
            (Delivery::Text(form), TargetStatus::Ok | TargetStatus::Warn) => Self::Text(form),
            (Delivery::Native, TargetStatus::Ok) => Self::Exact,
            (Delivery::Native, TargetStatus::Warn) if spec.autoload_type != spec.target_type => {
                Self::Declared
            }
            (Delivery::Native, TargetStatus::Warn) => Self::Caveat,
        }
    }

    /// The stable label of the outcome, its text form after a colon.
    pub fn label(self) -> String {
        match self {
            Self::Exact => "exact".to_string(),
            Self::Declared => "declared".to_string(),
            Self::Caveat => "caveat".to_string(),
            Self::Text(form) => format!("text:{}", form.label()),
            Self::Refused => "refused".to_string(),
        }
    }
}

/// One column in one target: its closed outcome and the column spec `rivet load` builds.
#[derive(Debug, Clone, Serialize)]
pub struct TargetDelivery {
    pub outcome: TargetOutcome,
    pub spec: TargetColumnSpec,
}

impl TypeMapping {
    /// The outcome of this mapped column in `target`, through the target resolver `rivet load` reads.
    pub fn deliver_to(&self, target: ExportTarget) -> TargetDelivery {
        let spec = target.resolve_column(TargetInput::from(self));
        TargetDelivery {
            outcome: TargetOutcome::of(self.delivery, &spec),
            spec,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::types::outcome::TargetOutcome;
    use crate::types::target::ExportTarget;
    use crate::types::{RivetType, SourceColumn, TextForm, TypeMapping};

    /// A text-delivered column is its form on every target and a refused one is refused whatever its delivery.
    #[test]
    fn a_text_form_is_its_form_everywhere_and_a_failed_resolution_is_refused() {
        let text =
            TypeMapping::from_source(&SourceColumn::simple("c", "inet", true), RivetType::String)
                .with_text(TextForm::InetText);
        for target in ExportTarget::ALL {
            assert_eq!(
                text.deliver_to(target).outcome,
                TargetOutcome::Text(TextForm::InetText)
            );
        }
        let int =
            TypeMapping::from_source(&SourceColumn::simple("c", "int8", true), RivetType::Int64);
        assert_eq!(
            int.deliver_to(ExportTarget::BigQuery).outcome,
            TargetOutcome::Exact
        );
        let unsupported = TypeMapping::from_source(
            &SourceColumn::simple("c", "x", true),
            RivetType::Unsupported {
                native_type: "x".into(),
                reason: "no mapping".into(),
            },
        );
        assert_eq!(
            unsupported.deliver_to(ExportTarget::ClickHouse).outcome,
            TargetOutcome::Refused
        );
    }

    /// A warned native column is `declared` when a bare autoload reads another type and `caveat` when it reads the same one.
    #[test]
    fn a_warned_native_column_is_declared_only_when_its_autoload_type_differs() {
        let json =
            TypeMapping::from_source(&SourceColumn::simple("c", "jsonb", true), RivetType::Json);
        let declared = json.deliver_to(ExportTarget::BigQuery);
        assert_ne!(declared.spec.autoload_type, declared.spec.target_type);
        assert_eq!(declared.outcome, TargetOutcome::Declared);
        let date =
            TypeMapping::from_source(&SourceColumn::simple("c", "date", true), RivetType::Date);
        let caveat = date.deliver_to(ExportTarget::ClickHouse);
        assert_eq!(caveat.spec.autoload_type, caveat.spec.target_type);
        assert_eq!(caveat.outcome, TargetOutcome::Caveat);
    }
}
