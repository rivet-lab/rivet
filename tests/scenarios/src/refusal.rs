//! Fail-loud bodies that take the engine axis: a condition one product enum varies, triggered through the product's own config load.

use rivet::config::SourceType;
use rivet::config::capability::Capability;
use rivet::config::capability_cells::cell;
use rivet::config::{Config, ExportMode};
use rivet::error::error_code;

/// An export mode the engine does not carry is refused by the seam's code when a config asks for it, and a mode it carries loads.
pub fn a_mode_the_engine_does_not_carry_is_refused_by_its_code(engine: SourceType) {
    for mode in ExportMode::ALL {
        let c = cell(engine, Capability::Mode(mode));
        let probe = c.probe.expect("every export mode has a probe config");
        let loaded = Config::from_yaml(&probe);
        match (c.refusal, loaded) {
            (Some(r), Err(e)) => assert_eq!(
                error_code(&e),
                Some(r.code),
                "{engine:?} x {mode:?}: refused by another code: {e:#}"
            ),
            (Some(r), Ok(_)) => panic!("{engine:?} x {mode:?}: loaded, the seam owes {}", r.code),
            (None, Ok(_)) => {}
            (None, Err(e)) => panic!("{engine:?} x {mode:?}: the engine carries it, yet: {e:#}"),
        }
    }
}
