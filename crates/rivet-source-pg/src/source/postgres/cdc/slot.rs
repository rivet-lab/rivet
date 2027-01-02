//! The replication slot: whether it exists, which plugin writes it, how it is created and dropped.

use crate::config::TlsConfig;
use crate::config::dial::postgres::Pg;
use crate::error::Result;
use crate::source::cdc::PriorRun;
use crate::source::engine_interface::SourceLink;
use crate::source::postgres::pgoutput_stream::SlotRef;
use crate::source::postgres::slot_move::holding_slot;
use crate::source::postgres::table_names::TableNames;
use crate::source::postgres::{pgoutput_stream, publication};
use postgres::Client;
use postgres::types::Type;

/// The run-start warning emitted when a logical replication slot has to be CREATED — i.e.
pub(crate) fn slot_created_warning(slot: &str) -> String {
    format!(
        "pg cdc: creating replication slot '{slot}' — capture starts at the CURRENT WAL \
         position, so changes written before now are NOT captured. On a first run this is \
         expected. If this slot existed before, it was dropped or invalidated and the changes \
         since then are not in this stream. {} Set `cdc.checkpoint:` to turn this case into a \
         hard error instead of a warning.",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether the replication slot `slot` exists on the server at `url`.
pub fn slot_exists(url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<bool> {
    slot_exists_on(
        &mut crate::source::postgres::connect_client(url, tls)?,
        slot,
    )
}

/// Whether the replication slot `slot` exists on the server `client` is connected to.
pub(crate) fn slot_exists_on(client: &mut Client, slot: &str) -> Result<bool> {
    Ok(client
        .query_typed_one(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            &[(&slot, Type::NAME)],
        )
        .pg()?
        .get(0))
}

/// The output plugin a logical slot was created with; fixed for the slot's life.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SlotPlugin {
    TestDecoding,
    Pgoutput,
    Other(String),
}

impl SlotPlugin {
    /// The plugin named by `pg_replication_slots.plugin`.
    pub(crate) fn from_name(name: &str) -> Self {
        match name {
            "test_decoding" => Self::TestDecoding,
            "pgoutput" => Self::Pgoutput,
            other => Self::Other(other.to_string()),
        }
    }

    /// The `plugin` text the server holds for this plugin.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::TestDecoding => "test_decoding",
            Self::Pgoutput => "pgoutput",
            Self::Other(n) => n,
        }
    }
}

/// Text rows of a catalog query: one `Vec<Option<String>>` per row, cells in select order.
pub(crate) trait CatalogRows {
    /// The rows of `sql` run with the one parameter `arg`, a `name`.
    fn text_rows(&mut self, sql: &str, arg: &str) -> Result<Vec<Vec<Option<String>>>>;
}

/// A slot that is there: its plugin and the position it is confirmed at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FoundSlot {
    pub(crate) plugin: SlotPlugin,
    pub(crate) confirmed: Option<String>,
}

/// The logical slot `slot` on `client`, read in one question, or `None` when it does not exist.
pub(crate) fn slot_on<C: CatalogRows>(client: &mut C, slot: &str) -> Result<Option<FoundSlot>> {
    let rows = client.text_rows(
        "SELECT plugin::pg_catalog.text, confirmed_flush_lsn::pg_catalog.text \
         FROM pg_replication_slots WHERE slot_name = $1",
        slot,
    )?;
    let confirmed = rows.first().and_then(|r| r.get(1).cloned().flatten());
    Ok(slot_plugin_from_rows(&rows).map(|plugin| FoundSlot { plugin, confirmed }))
}

/// The plugin of the logical slot `slot` on `client`, or `None` when the slot does not exist.
pub(crate) fn slot_plugin_on<C: CatalogRows>(
    client: &mut C,
    slot: &str,
) -> Result<Option<SlotPlugin>> {
    Ok(slot_on(client, slot)?.map(|found| found.plugin))
}

/// The plugin the first `pg_replication_slots` row names; a NULL plugin reads as the empty name.
pub(crate) fn slot_plugin_from_rows(rows: &[Vec<Option<String>>]) -> Option<SlotPlugin> {
    rows.first()
        .map(|r| SlotPlugin::from_name(r.first().cloned().flatten().unwrap_or_default().as_str()))
}

/// The refusal for an existing slot whose plugin rivet cannot read.
pub(crate) fn slot_plugin_refusal(slot: &str, plugin: &SlotPlugin) -> String {
    format!(
        "pg cdc: slot '{slot}' uses the '{}' output plugin, but rivet reads 'pgoutput' and 'test_decoding' slots only. \
         Drop the slot (`SELECT pg_drop_replication_slot('{slot}')`) and re-baseline the stream, or point `cdc.slot` at a different name.",
        plugin.name()
    )
}

/// An existing slot is reused only when its plugin is `test_decoding` or `pgoutput`; any other plugin is refused by code.
pub(crate) fn refuse_a_foreign_slot_plugin(slot: &str, existing: Option<SlotPlugin>) -> Result<()> {
    match existing.filter(|p| matches!(p, SlotPlugin::Other(_))) {
        Some(plugin) => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "{}",
            slot_plugin_refusal(slot, &plugin)
        ),
        None => Ok(()),
    }
}

/// Drop the replication slot `slot`, waiting for the server to release a slot the closed stream still holds.
pub fn drop_slot(url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<()> {
    let mut client = crate::source::postgres::connect_client(url, tls)?;
    retry_drop(
        || {
            client
                .execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .map(|_| ())
        },
        |e| log::debug!(target: "rivet::source::postgres::cdc", "pg cdc: slot '{slot}' not dropped yet: {e}"),
        || std::thread::sleep(std::time::Duration::from_millis(200)),
    )
    .pg()?;
    pgoutput_stream::drop_publications(&mut client, slot);
    Ok(())
}

/// How many times a failed slot drop is retried before its error is returned.
const DROP_SLOT_RETRIES: u32 = 25;

/// Runs `attempt`, retrying a failure up to [`DROP_SLOT_RETRIES`] times with `pause` between tries.
fn retry_drop<E>(
    mut attempt: impl FnMut() -> std::result::Result<(), E>,
    mut note: impl FnMut(&E),
    mut pause: impl FnMut(),
) -> std::result::Result<(), E> {
    let mut tries = 0;
    loop {
        match attempt() {
            Ok(()) => return Ok(()),
            Err(e) if tries < DROP_SLOT_RETRIES => {
                note(&e);
                tries += 1;
                pause();
            }
            Err(e) => return Err(e),
        }
    }
}

/// The refusal for a missing slot, naming exactly the prior-run evidence the caller checked.
pub(crate) fn pg_slot_missing_refusal(slot: &str, prior: PriorRun) -> String {
    const CKPT: &str = "the checkpoint file holds a position from a prior run";
    const SNAP: &str = "this export's snapshot is on record (the state DB's `cdc_snapshot` row \
                        or the destination's snapshot/_SUCCESS marker)";
    let evidence = match (prior.checkpoint, prior.snapshot) {
        (true, true) => format!("{CKPT} and {SNAP}"),
        (true, false) => CKPT.to_string(),
        (false, _) => SNAP.to_string(),
    };
    format!(
        "pg cdc: slot '{slot}' is missing but {evidence} — the slot was dropped or invalidated, \
         and the changes since then are no longer in the log. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// What `open` does about the slot: reuse it, create it, or refuse with the text to show.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SlotAction {
    Reuse,
    Create,
    Refuse(String),
}

/// Decides [`SlotAction`] from whether the slot exists and the prior-run evidence found.
pub(crate) fn slot_action(slot: &str, exists: bool, prior: PriorRun) -> SlotAction {
    if exists {
        SlotAction::Reuse
    } else if prior.any() {
        SlotAction::Refuse(pg_slot_missing_refusal(slot, prior))
    } else {
        SlotAction::Create
    }
}

/// Refuse a slot the first run cannot create or read, and one whose publication cannot carry a captured table; writes nothing on the server.
pub(crate) fn refuse_an_unpublished_table(source: SourceLink<'_>, at: SlotRef<'_>) -> Result<()> {
    crate::source::postgres::PostgresSource::asked(source, |client| {
        refuse_an_unpublished_table_on(client, at)
    })
}

/// The places of the new `streams` that something on the server sets apart: a slot, a publication or an interrupted move of their name, or a table PostgreSQL does not publish whole; each of them when the server does not answer.
pub(crate) fn asked_alone(source: SourceLink<'_>, streams: &[SlotRef<'_>]) -> Vec<usize> {
    let asked = crate::source::postgres::PostgresSource::asked(source, |client| {
        let mut names = TableNames::quiet_of(
            client,
            &streams
                .iter()
                .flat_map(|s| s.tables)
                .cloned()
                .collect::<Vec<_>>(),
        );
        let (mut tables, mut alone) = (Vec::new(), Vec::new());
        for (at, stream) in (0i64..).zip(streams) {
            match publication::quoted_tables(client, stream.tables, &mut names) {
                Ok(quoted) => tables.extend(quoted.into_iter().map(|t| (at, t))),
                Err(_) => alone.push(at),
            }
        }
        let (at, tables): (Vec<i64>, Vec<String>) = tables.into_iter().unzip();
        let slots: Vec<&str> = streams.iter().map(|s| s.slot).collect();
        let held: Vec<String> = slots.iter().map(|s| holding_slot(s)).collect();
        let published: Vec<&str> = streams.iter().map(|s| s.publication).collect();
        let rows = client
            .query_typed(
                "SELECT s.at - 1 FROM unnest($1::pg_catalog.text[], $2::pg_catalog.text[], $3::pg_catalog.text[]) \
                          WITH ORDINALITY AS s(slot, held, published, at) \
                  WHERE EXISTS (SELECT 1 FROM pg_replication_slots r WHERE r.slot_name IN (s.slot, s.held)) \
                     OR EXISTS (SELECT 1 FROM pg_publication p WHERE p.pubname = s.published) \
                 UNION \
                 SELECT t.at FROM unnest($4::pg_catalog.int8[], $5::pg_catalog.text[]) AS t(at, name) \
                   JOIN pg_class c ON c.oid = to_regclass(t.name) \
                  WHERE c.relkind = 'm' \
                     OR EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attgenerated = 's' AND NOT a.attisdropped) \
                 ORDER BY 1",
                &[
                    (&slots, Type::TEXT_ARRAY),
                    (&held, Type::TEXT_ARRAY),
                    (&published, Type::TEXT_ARRAY),
                    (&at, Type::INT8_ARRAY),
                    (&tables, Type::TEXT_ARRAY),
                ],
            )
            .pg()?;
        alone.extend(rows.iter().map(|r| r.get::<_, i64>(0)));
        Ok(alone
            .into_iter()
            .filter_map(|at| usize::try_from(at).ok())
            .collect())
    });
    asked.unwrap_or_else(|_| (0..streams.len()).collect())
}

/// [`refuse_an_unpublished_table`] asked on `client`.
fn refuse_an_unpublished_table_on(client: &mut postgres::Client, at: SlotRef<'_>) -> Result<()> {
    let mut names = TableNames::quiet_of(client, at.tables);
    match slot_plugin_on(client, at.slot)? {
        Some(SlotPlugin::Pgoutput) if !at.tables.is_empty() => {
            publication::refuse_a_short_publication(client, at, &mut names)
        }
        None => seeded!(
            "check-skips-the-first-slot",
            Ok(()),
            pgoutput_stream::rehearse_slot(client, at, &mut names)
        ),
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::postgres::cdc;
    use crate::source::postgres::cdc::slot::{
        CatalogRows, DROP_SLOT_RETRIES, FoundSlot, SlotPlugin, drop_slot, pg_slot_missing_refusal,
        refuse_a_foreign_slot_plugin, refuse_an_unpublished_table, refuse_an_unpublished_table_on,
        retry_drop, slot_created_warning, slot_on, slot_plugin_from_rows, slot_plugin_on,
        slot_plugin_refusal,
    };
    use crate::source::postgres::cdc::test_support::{CONN, row};
    use postgres::{Client, NoTls};

    /// A failed slot drop is retried, pausing once per retry, until it succeeds.
    #[test]
    fn a_slot_drop_that_fails_then_succeeds_is_retried_until_it_does() {
        let (mut calls, mut pauses, mut noted) = (0u32, 0u32, 0u32);
        let out = retry_drop(
            || {
                calls += 1;
                if calls <= 3 { Err("held") } else { Ok(()) }
            },
            |_| noted += 1,
            || pauses += 1,
        );
        assert_eq!(out, Ok(()));
        assert_eq!((calls, pauses, noted), (4, 3, 3));
    }

    /// A slot drop that never succeeds is tried once plus every retry, then its last error is returned.
    #[test]
    fn a_slot_drop_that_never_succeeds_gives_up_after_its_retries_with_the_last_error() {
        let (mut calls, mut pauses) = (0u32, 0u32);
        let out = retry_drop(
            || {
                calls += 1;
                Err(calls)
            },
            |_| {},
            || {
                pauses += 1;
                assert!(pauses <= DROP_SLOT_RETRIES + 5, "the retry loop never ends");
            },
        );
        assert_eq!(out, Err(DROP_SLOT_RETRIES + 1));
        assert_eq!((calls, pauses), (DROP_SLOT_RETRIES + 1, DROP_SLOT_RETRIES));
    }

    /// A slot drop that succeeds at once neither pauses nor notes.
    #[test]
    fn a_slot_drop_that_succeeds_at_once_does_not_pause() {
        let (mut pauses, mut noted) = (0u32, 0u32);
        let out: std::result::Result<(), &str> =
            retry_drop(|| Ok(()), |_| noted += 1, || pauses += 1);
        assert_eq!(out, Ok(()));
        assert_eq!((pauses, noted), (0, 0));
    }

    /// A slot on a server that does not answer is not reported as dropped.
    #[test]
    fn a_slot_is_not_dropped_on_a_server_that_does_not_answer() {
        let url = format!(
            "postgresql://u@127.0.0.1:{}/d",
            crate::test_stub::CLOSED_PORT
        );
        crate::error::assert_coded(
            &drop_slot(&url, "s", None).unwrap_err(),
            "RIVET_SOURCE_CONNECT_FAILED",
            2,
        );
    }

    /// A plugin name from `pg_replication_slots` maps to its reader; an unknown one keeps its name.
    #[test]
    fn a_slot_plugin_is_read_from_its_catalog_name() {
        assert_eq!(
            SlotPlugin::from_name("test_decoding"),
            SlotPlugin::TestDecoding
        );
        assert_eq!(SlotPlugin::from_name("pgoutput"), SlotPlugin::Pgoutput);
        assert_eq!(
            SlotPlugin::from_name("wal2json"),
            SlotPlugin::Other("wal2json".into())
        );
        for name in ["test_decoding", "pgoutput", "wal2json"] {
            assert_eq!(SlotPlugin::from_name(name).name(), name);
        }
    }

    /// The refusal for a foreign plugin names the slot, the plugin and the way out.
    #[test]
    fn the_foreign_plugin_refusal_names_the_slot_the_plugin_and_the_remedy() {
        let text = slot_plugin_refusal("s1", &SlotPlugin::Other("wal2json".into()));
        assert_eq!(
            text,
            "pg cdc: slot 's1' uses the 'wal2json' output plugin, but rivet reads 'pgoutput' and 'test_decoding' slots only. \
             Drop the slot (`SELECT pg_drop_replication_slot('s1')`) and re-baseline the stream, or point `cdc.slot` at a different name."
        );
    }

    /// A reused slot passes only for no slot, `test_decoding` or `pgoutput`; any other plugin is refused by code with the slot's name.
    #[test]
    fn a_reused_slot_is_refused_unless_rivet_reads_its_plugin_or_it_is_absent() {
        assert!(refuse_a_foreign_slot_plugin("s1", None).is_ok());
        assert!(refuse_a_foreign_slot_plugin("s1", Some(SlotPlugin::TestDecoding)).is_ok());
        assert!(refuse_a_foreign_slot_plugin("s1", Some(SlotPlugin::Pgoutput)).is_ok());
        let plugin = SlotPlugin::Other("wal2json".into());
        let err = refuse_a_foreign_slot_plugin("s1", Some(plugin.clone())).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert!(format!("{err:#}").contains(&slot_plugin_refusal("s1", &plugin)));
    }

    struct FakeCatalog {
        rows: Vec<Vec<Option<String>>>,
        fail: bool,
        seen: Vec<(String, String)>,
    }

    impl CatalogRows for FakeCatalog {
        fn text_rows(&mut self, sql: &str, arg: &str) -> Result<Vec<Vec<Option<String>>>> {
            self.seen.push((sql.to_string(), arg.to_string()));
            if self.fail {
                test_bail!("catalog down");
            }
            Ok(self.rows.clone())
        }
    }

    fn fake(rows: Vec<Vec<Option<String>>>) -> FakeCatalog {
        FakeCatalog {
            rows,
            fail: false,
            seen: Vec::new(),
        }
    }

    /// The first `pg_replication_slots` row names the plugin; no row is no slot, a NULL plugin is the empty name.
    #[test]
    fn a_slot_plugin_is_read_from_the_first_catalog_row() {
        assert_eq!(slot_plugin_from_rows(&[]), None);
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("pgoutput")])]),
            Some(SlotPlugin::Pgoutput)
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("test_decoding")])]),
            Some(SlotPlugin::TestDecoding)
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("wal2json")])]),
            Some(SlotPlugin::Other("wal2json".into()))
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[None])]),
            Some(SlotPlugin::Other(String::new()))
        );
        assert_eq!(
            slot_plugin_from_rows(&[row(&[Some("pgoutput")]), row(&[Some("wal2json")])]),
            Some(SlotPlugin::Pgoutput)
        );
    }

    /// `slot_plugin_on` asks the catalog for the slot by name and returns what the rows say, or the catalog's error.
    #[test]
    fn the_slot_plugin_lookup_queries_the_slot_and_maps_its_rows() {
        let mut c = fake(vec![row(&[Some("pgoutput")])]);
        assert_eq!(
            slot_plugin_on(&mut c, "s_orders").unwrap(),
            Some(SlotPlugin::Pgoutput)
        );
        assert_eq!(c.seen.len(), 1);
        assert!(c.seen[0].0.contains("pg_replication_slots"));
        assert_eq!(c.seen[0].1, "s_orders");
        assert_eq!(slot_plugin_on(&mut fake(vec![]), "s_orders").unwrap(), None);
        let mut down = fake(vec![row(&[Some("pgoutput")])]);
        down.fail = true;
        let err = slot_plugin_on(&mut down, "s_orders").unwrap_err();
        assert!(format!("{err:#}").contains("catalog down"));
    }

    /// One question answers for the plugin and the confirmed position; a slot with no position has none.
    #[test]
    fn a_slot_and_its_position_are_read_in_one_question() {
        for confirmed in [Some("0/20"), None] {
            let mut c = fake(vec![row(&[Some("pgoutput"), confirmed])]);
            let found = FoundSlot {
                plugin: SlotPlugin::Pgoutput,
                confirmed: confirmed.map(str::to_string),
            };
            assert_eq!(slot_on(&mut c, "s_orders").unwrap(), Some(found));
            assert_eq!(c.seen.len(), 1);
        }
        assert_eq!(slot_on(&mut fake(vec![]), "s_orders").unwrap(), None);
    }

    /// Live: `text_rows` on a real client returns the server's rows, text cells and NULLs; the slot and relation lookups read them.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_pg_catalog_rows_are_the_servers_text_cells() {
        let mut c = Client::connect(CONN, NoTls).unwrap();
        let slot = crate::object_name::unique_name("rivet_catrows_slot");
        let schema = crate::object_name::unique_name("rivet_catrows_s");
        let table = crate::object_name::unique_name("Rivet_Catrows_T");
        let cleanup = |c: &mut Client| {
            c.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .unwrap();
            c.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                .unwrap();
        };
        cleanup(&mut c);
        c.execute(
            "SELECT pg_create_logical_replication_slot($1, 'test_decoding')",
            &[&slot],
        )
        .unwrap();
        c.batch_execute(&format!(
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.\"{table}\" (id int)"
        ))
        .unwrap();
        assert_eq!(
            c.text_rows("SELECT $1::text, NULL::text, 'b'::text", "abc")
                .unwrap(),
            vec![vec![Some("abc".to_string()), None, Some("b".to_string())]]
        );
        assert_eq!(
            c.text_rows("SELECT $1::text WHERE false", "abc").unwrap(),
            Vec::<Vec<Option<String>>>::new()
        );
        assert_eq!(
            c.text_rows(
                "SELECT x::text FROM generate_series(1, 3) x WHERE $1 = 'go'",
                "go"
            )
            .unwrap(),
            vec![
                vec![Some("1".to_string())],
                vec![Some("2".to_string())],
                vec![Some("3".to_string())]
            ]
        );
        assert_eq!(
            slot_plugin_on(&mut c, &slot).unwrap(),
            Some(SlotPlugin::TestDecoding)
        );
        cleanup(&mut c);
        assert_eq!(slot_plugin_on(&mut c, &slot).unwrap(), None);
    }

    /// A created slot means capture starts at the CURRENT WAL position, so anything written earlier is unreachable.
    #[test]
    fn the_created_slot_warning_names_the_loss_and_the_remedy() {
        assert_eq!(
            slot_created_warning("rivet_orders"),
            "pg cdc: creating replication slot 'rivet_orders' — capture starts at the CURRENT \
             WAL position, so changes written before now are NOT captured. On a first run this \
             is expected. If this slot existed before, it was dropped or invalidated and the \
             changes since then are not in this stream. Re-baseline the stream in one run: \
             delete the checkpoint file if there is one; move every file out of the export's \
             destination (for a `tables:` export, every table's directory under it): the parts \
             there still hold rows the source may no longer have, and each table's \
             snapshot/_SUCCESS marker goes with them; delete the export's `cdc_snapshot` rows \
             (one per table) from the state DB; give the export `cdc.initial: snapshot` if it \
             has none; and if a warehouse load consumes this stream, truncate its \
             `<table>__changes` table before the next load. That run anchors FIRST and re-reads \
             every table after, so nothing falls between the two. A separate `mode: full` export \
             does not re-baseline the stream. Set `cdc.checkpoint:` to turn this case into a \
             hard error instead of a warning."
        );
    }

    /// The anchor step (`initial: snapshot` / `backfill:`) can find both kinds of evidence; the refusal names both.
    #[test]
    fn the_missing_slot_refusal_names_the_checkpoint_and_the_snapshot_when_both_were_found() {
        let both = cdc::PriorRun {
            checkpoint: true,
            snapshot: true,
        };
        assert_eq!(
            pg_slot_missing_refusal("rivet_orders", both),
            format!(
                "pg cdc: slot 'rivet_orders' is missing but the checkpoint file holds a position from \
             a prior run and this export's snapshot is on record (the state DB's \
             `cdc_snapshot` row or the destination's snapshot/_SUCCESS marker) — the slot was \
             dropped or invalidated, and the changes since then are no longer in the log. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        );
    }

    /// Every (slot exists × checkpoint × snapshot) cell: reuse, create on no evidence, refuse naming what was found.
    #[test]
    fn slot_action_reuses_creates_or_refuses_by_existence_and_evidence() {
        use crate::source::postgres::cdc::PriorRun;
        use crate::source::postgres::cdc::slot::{SlotAction, slot_action};
        let prior = |checkpoint, snapshot| PriorRun {
            checkpoint,
            snapshot,
        };
        for (c, n) in [(false, false), (true, false), (false, true), (true, true)] {
            assert_eq!(slot_action("s", true, prior(c, n)), SlotAction::Reuse);
        }
        assert_eq!(
            slot_action("s", false, prior(false, false)),
            SlotAction::Create,
            "no prior-run evidence is a first run: the slot is created"
        );
        for (c, n, lead) in [
            (
                true,
                false,
                "pg cdc: slot 's' is missing but the checkpoint file holds a position from a prior run — ",
            ),
            (
                false,
                true,
                "pg cdc: slot 's' is missing but this export's snapshot is on record (the state DB's `cdc_snapshot` row or the destination's snapshot/_SUCCESS marker) — ",
            ),
            (
                true,
                true,
                "pg cdc: slot 's' is missing but the checkpoint file holds a position from a prior run and this export's snapshot is on record",
            ),
        ] {
            match slot_action("s", false, prior(c, n)) {
                SlotAction::Refuse(why) => assert!(why.starts_with(lead), "({c}, {n}): {why}"),
                other @ (SlotAction::Reuse | SlotAction::Create) => {
                    panic!("({c}, {n}) must refuse, got {other:?}")
                }
            }
        }
    }

    /// A first run whose server gives no answer is not one the server would accept.
    #[test]
    fn a_first_slot_nobody_answers_for_is_not_accepted() {
        let at = crate::source::postgres::pgoutput_stream::SlotRef::from("s");
        let asked = refuse_an_unpublished_table(
            crate::source::engine_interface::SourceLink::alone(
                "postgresql://u:p@127.0.0.1:1/db",
                None,
            ),
            at,
        );
        assert!(asked.is_err(), "no server has answered");
    }

    /// The publication of a slot in use is asked about only for tables it has to carry.
    #[test]
    fn a_publication_is_asked_about_only_for_captured_tables() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        use postgres::types::Type;
        let text = |s: &str| Some(s.as_bytes().to_vec());
        for tables in [vec![], vec!["t".to_string()]] {
            let mut columns = vec![Type::TEXT.oid(); 5];
            columns.push(Type::BOOL.oid());
            let relation = ["t", "public", "t", "r", "p"].map(text);
            let (url, _queries) = answering_server(Answer::Scripted(vec![
                Script {
                    statement: "FROM pg_replication_slots",
                    params: vec![Type::NAME.oid()],
                    columns: vec![Type::TEXT.oid(); 2],
                    rows: vec![vec![text("pgoutput"), text("0/20")]],
                },
                Script {
                    statement: "AS on_search_path",
                    params: vec![Type::TEXT_ARRAY.oid(); 2],
                    columns,
                    rows: vec![relation.into_iter().chain([Some(vec![1])]).collect()],
                },
            ]));
            let at = crate::source::postgres::pgoutput_stream::SlotRef {
                tables: &tables,
                ..crate::source::postgres::pgoutput_stream::SlotRef::from("s")
            };
            let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
            let asked = refuse_an_unpublished_table_on(&mut client, at);
            assert_eq!(asked.is_err(), !tables.is_empty(), "{tables:?}: {asked:?}");
        }
    }
}
