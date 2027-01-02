- **The warning about a long unread MySQL binary log has another log prefix.** When `check` or `doctor` skips the
  search for a removed table because more than 256 MB of the log are unread, the same text now comes from
  `rivet_pipeline::pipeline::cdc_admission`, not from `rivet::source::mysql::cdc`. A filter in `RUST_LOG` by the old
  name no longer matches it.
