//! The replication slots PostgreSQL keeps for a stream, as the shared pipeline asks about them.

use crate::config::TlsConfig;
use crate::error::Result;
use crate::source::engine_interface::{CdcAnchor, CdcSlots, ReplacedTable, SlotMove};
use crate::source::postgres;
use crate::source::postgres::cdc;
use crate::source::postgres::cdc::slot::SlotPlugin;
use crate::source::postgres::interface;
use crate::source::postgres::slot_move;

/// PostgreSQL's logical replication slots.
pub(crate) struct PgSlots;

impl CdcSlots for PgSlots {
    fn exists(&self, url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<bool> {
        cdc::slot::slot_exists(url, slot, tls)
    }

    fn over_a_replaced_table(
        &self,
        url: &str,
        slot: &str,
        tls: Option<&TlsConfig>,
    ) -> Result<ReplacedTable> {
        let plugin = cdc::slot::slot_plugin_on(&mut postgres::connect_client(url, tls)?, slot)?;
        Ok(read_through(plugin.as_ref(), slot))
    }

    fn drop_slot(&self, url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<()> {
        cdc::slot::drop_slot(url, slot, tls)
    }

    fn drop_statement(&self, slot: &str) -> String {
        format!("SELECT pg_drop_replication_slot('{slot}')")
    }

    fn new_plugin(&self) -> &'static str {
        "pgoutput"
    }

    fn move_to_new_plugin(&self, at: &CdcAnchor<'_>) -> Result<SlotMove> {
        slot_move::move_slot(
            &mut postgres::connect_client(at.source.url, at.source.tls)?,
            interface::slot_of(at),
        )
    }
}

/// What the stream of `slot` reads of a replaced table: `pgoutput` names a table by its publication, the text plugin by its name.
fn read_through(plugin: Option<&SlotPlugin>, slot: &str) -> ReplacedTable {
    if plugin == Some(&SlotPlugin::Pgoutput) {
        return ReplacedTable::Unread {
            why: "The slot uses the 'pgoutput' plugin, which sends only the changes of the tables \
                  published for it, and the new table is not one of them."
                .to_string(),
        };
    }
    ReplacedTable::ReadsOn {
        skip_old: format!("SELECT pg_replication_slot_advance('{slot}', pg_current_wal_lsn())"),
    }
}

#[cfg(test)]
mod tests {
    use crate::source::engine_interface::{CdcSlots, ReplacedTable};
    use crate::source::postgres::cdc::slot::SlotPlugin;
    use crate::source::postgres::slots::{PgSlots, read_through};

    /// Only the text plugin reads on by the table's name, past a statement that names the slot.
    #[test]
    fn a_replaced_table_reads_on_only_through_the_text_plugin() {
        let unread = read_through(Some(&SlotPlugin::Pgoutput), "s1");
        assert!(matches!(&unread, ReplacedTable::Unread { why } if why.contains("'pgoutput'")));
        for plugin in [None, Some(&SlotPlugin::TestDecoding)] {
            let skip_old =
                "SELECT pg_replication_slot_advance('s1', pg_current_wal_lsn())".to_string();
            assert_eq!(
                read_through(plugin, "s1"),
                ReplacedTable::ReadsOn { skip_old }
            );
        }
    }

    /// The statement and the plugin an operator is told.
    #[test]
    fn the_operator_is_told_the_servers_own_words() {
        assert_eq!(
            PgSlots.drop_statement("s1"),
            "SELECT pg_drop_replication_slot('s1')"
        );
        assert_eq!(PgSlots.new_plugin(), "pgoutput");
    }
}
