//! The publication a `pgoutput` slot is read through: created and extended by rivet when it may, otherwise named in a refusal.

use crate::answer::{Evidence, Question};
use crate::config::dial::postgres::{POSTGRES, Pg as _};
use crate::error::codes;
use anyhow::Context;
use postgres::Client;
use postgres::error::SqlState;
use postgres::types::Type;

use crate::error::Result;
use crate::source::postgres::cdc::PgChangeStream;
use crate::source::postgres::cdc::old_image::{OldImage, no_old_key_cause};
use crate::source::postgres::pgoutput_stream::SlotRef;
use crate::source::postgres::table_names::TableNames;

/// One captured table as the catalog spells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PubTable {
    pub(crate) schema: String,
    pub(crate) table: String,
}

impl PubTable {
    /// The `schema.table` a reader sees.
    fn plain(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }

    /// The quoted `"schema"."table"`.
    fn quoted(&self) -> String {
        use crate::sql::dialect::SqlEngine::Postgres;
        use crate::sql::quote_ident;
        format!(
            "{}.{}",
            quote_ident(Postgres, &self.schema),
            quote_ident(Postgres, &self.table)
        )
    }
}

/// How a publication carries one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Carried {
    pub(crate) table: PubTable,
    /// Only some columns are sent.
    pub(crate) some_columns: bool,
    /// Only the rows a filter admits are sent.
    pub(crate) some_rows: bool,
    /// Only the partitioned table above it is a member, so a detach takes it out.
    pub(crate) by_parent: bool,
}

/// What the catalog holds for one publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObservedPublication {
    pub(crate) every_operation: bool,
    /// It sends the values of stored generated columns.
    pub(crate) generated: bool,
    pub(crate) carried: Vec<Carried>,
    /// What rivet recorded on it, when rivet created it.
    pub(crate) ours: Option<Mark>,
}

/// What a stream over `desired` finds wrong with a publication.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Shortfall {
    /// The tables it does not carry.
    pub(crate) lacks: Vec<PubTable>,
    /// The tables it carries only while they stay partitions of a member.
    pub(crate) by_parent: Vec<PubTable>,
    /// Every other reason a change would not arrive whole.
    pub(crate) narrows: Vec<String>,
}

/// Name every way `observed` would keep a change of a `desired` table from arriving whole; more tables than asked are fine.
pub(crate) fn shortfall(desired: &[PubTable], observed: &ObservedPublication) -> Shortfall {
    let mut out = Shortfall::default();
    if !observed.every_operation {
        out.narrows
            .push("it does not publish insert, update, delete and truncate".to_string());
    }
    for want in desired {
        let Some(have) = observed.carried.iter().find(|c| c.table == *want) else {
            out.lacks.push(want.clone());
            continue;
        };
        if have.by_parent {
            out.by_parent.push(want.clone());
        }
        if have.some_columns {
            out.narrows
                .push(format!("it sends only some columns of {}", want.plain()));
        }
        if have.some_rows {
            out.narrows
                .push(format!("it sends only some rows of {}", want.plain()));
        }
    }
    out
}

/// The `ONLY "schema"."table"` member list; `ONLY` keeps inheritance children, which no export names, out.
fn members(tables: &[PubTable]) -> String {
    let each: Vec<String> = tables
        .iter()
        .map(|t| format!("ONLY {}", t.quoted()))
        .collect();
    each.join(", ")
}

/// The publication's name, quoted.
fn quoted_name(name: &str) -> String {
    crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Postgres, name)
}

/// The first PostgreSQL version whose publications can send the values of stored generated columns.
const GENERATED_FROM: i32 = 180_000;

/// The option under which a publication sends them.
const SENDS_GENERATED: &str = "publish_generated_columns = stored";

/// The statement that creates the publication over `tables` on a server of `version`.
pub(crate) fn create_statement(name: &str, tables: &[PubTable], version: i32) -> String {
    let with = if version >= GENERATED_FROM {
        format!(" WITH ({SENDS_GENERATED})")
    } else {
        String::new()
    };
    format!(
        "CREATE PUBLICATION {} FOR TABLE {}{with}",
        quoted_name(name),
        members(tables)
    )
}

/// The statement that adds `tables` to the publication.
fn add_statement(name: &str, tables: &[PubTable]) -> String {
    format!(
        "ALTER PUBLICATION {} ADD TABLE {}",
        quoted_name(name),
        members(tables)
    )
}

/// What rivet records in the comment of a publication it created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mark {
    /// The slot it was created for.
    pub(crate) slot: String,
    /// Every table rivet has put in it, as `schema.table`.
    pub(crate) tables: Vec<String>,
}

/// What the comment of a publication rivet created starts with; the slot and the tables of its [`Mark`] follow as JSON.
const OURS: &str = "Created by rivet: ";

impl Mark {
    /// The mark a publication's comment holds, when the comment is rivet's.
    fn read(comment: Option<&str>) -> Option<Self> {
        let (slot, tables) = serde_json::from_str(comment?.strip_prefix(OURS)?).ok()?;
        Some(Self { slot, tables })
    }

    /// This mark with `tables` added.
    fn with(mut self, tables: &[PubTable]) -> Self {
        for t in tables.iter().map(PubTable::plain) {
            if !self.tables.contains(&t) {
                self.tables.push(t);
            }
        }
        self
    }

    /// The statement that writes this mark on publication `name`.
    fn statement(&self, name: &str) -> String {
        let text = format!("{OURS}{}", serde_json::json!([self.slot, self.tables]));
        format!(
            "COMMENT ON PUBLICATION {} IS E'{}'",
            quoted_name(name),
            text.replace('\\', "\\\\").replace('\'', "''")
        )
    }
}

/// The server's version as `server_version_num`.
pub(crate) fn server_version_num(client: &mut Client) -> Result<i32> {
    let v: String = client
        .query_typed_one("SELECT current_setting('server_version_num')", &[])
        .pg()?
        .get(0);
    Ok(v.parse().unwrap_or(0))
}

/// The first PostgreSQL version whose publications carry column lists, row filters and whole schemas.
const NARROWED_FROM: i32 = 150_000;

/// Read one publication from the catalog, each of its tables looked up by oid so the read does not grow with the database's other tables; `None` when it does not exist.
fn observe(client: &mut Client, name: &str) -> Result<Option<ObservedPublication>> {
    let version = server_version_num(client)?;
    let generated = if version >= GENERATED_FROM {
        "pubgencols = 's'"
    } else {
        "false"
    };
    let Some(head) = client
        .query_typed_opt(
            &format!(
                "SELECT pubinsert AND pubupdate AND pubdelete AND pubtruncate, \
                    obj_description(oid, 'pg_publication'), {generated} \
               FROM pg_publication WHERE pubname = $1"
            ),
            &[(&name, Type::NAME)],
        )
        .pg()?
    else {
        return Ok(None);
    };
    let narrowed = if version >= NARROWED_FROM {
        "EXISTS (SELECT 1 FROM (SELECT c.oid UNION ALL SELECT relid FROM pg_partition_ancestors(c.oid)) a(relid) \
                  WHERE a.relid IN (SELECT r.prrelid FROM pg_publication_rel r JOIN pg_publication q ON q.oid = r.prpubid \
                                     WHERE q.pubname = $1 AND r.prattrs IS NOT NULL)), \
         t.qual IS NOT NULL"
    } else {
        "false, false"
    };
    let by_schema = if version >= NARROWED_FROM {
        "AND NOT EXISTS (SELECT 1 FROM pg_publication_namespace s WHERE s.pnpubid = p.oid AND s.pnnspid = c.relnamespace)"
    } else {
        ""
    };
    let rows = client.query_typed(
        &format!(
            "SELECT c.nspname::pg_catalog.text, c.relname::pg_catalog.text, {narrowed}, \
                    NOT p.puballtables \
                      AND NOT EXISTS (SELECT 1 FROM pg_publication_rel m WHERE m.prpubid = p.oid AND m.prrelid = c.oid) \
                      {by_schema} \
               FROM pg_publication p, \
                    LATERAL pg_get_publication_tables(p.pubname::pg_catalog.text) t, \
                    LATERAL (SELECT k.oid, k.relname, k.relnamespace, \
                                    (SELECT n.nspname FROM pg_namespace n WHERE n.oid = k.relnamespace) AS nspname \
                               FROM pg_class k WHERE k.oid = t.relid OFFSET 0) c \
              WHERE p.pubname = $1"
        ),
        &[(&name, Type::NAME)],
    ).pg()?;
    Ok(Some(ObservedPublication {
        every_operation: head.get(0),
        generated: head.get(2),
        ours: Mark::read(head.get(1)),
        carried: rows
            .iter()
            .map(|r| Carried {
                table: PubTable {
                    schema: r.get(0),
                    table: r.get(1),
                },
                some_columns: r.get(2),
                some_rows: r.get(3),
                by_parent: r.get(4),
            })
            .collect(),
    }))
}

/// Resolve configured table names to the catalog's spelling.
fn resolve_tables(
    client: &mut Client,
    tables: &[String],
    names: &mut TableNames,
) -> Result<Vec<PubTable>> {
    let mut out: Vec<PubTable> = Vec::new();
    for cfg in tables {
        let Some((schema, table)) = names.of(client, cfg)?.elected.clone() else {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                "pg cdc: configured table '{cfg}' names no table of this database, so the publication cannot name it. \
                 Set `table:` to `schema.table` as the catalog spells it."
            );
        };
        let table = PubTable { schema, table };
        if !out.contains(&table) {
            out.push(table);
        }
    }
    Ok(out)
}

/// The captured tables as quoted SQL names.
pub(crate) fn quoted_tables(
    client: &mut Client,
    tables: &[String],
    names: &mut TableNames,
) -> Result<Vec<String>> {
    let resolved = resolve_tables(client, tables, names)?;
    Ok(resolved.iter().map(PubTable::quoted).collect())
}

/// Why a stream over `tables` cannot be read through a publication, if anything stands in the way.
pub(crate) fn unpublishable(
    client: &mut Client,
    tables: &[String],
    names: &mut TableNames,
) -> Result<Option<&'static str>> {
    let desired = resolve_tables(client, tables, names)?;
    let quoted: Vec<String> = desired.iter().map(PubTable::quoted).collect();
    let view: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM unnest($1::pg_catalog.text[]) AS t(name) \
               JOIN pg_class c ON c.oid = to_regclass(t.name) WHERE c.relkind = 'm')",
            &[&quoted],
        )
        .pg()?
        .get(0);
    if view {
        return Ok(Some(
            "the export captures a materialized view, which PostgreSQL cannot publish.",
        ));
    }
    let unsent = server_version_num(client)? < GENERATED_FROM
        && !stored_generated(client, &desired)?.is_empty();
    Ok(unsent.then_some(
        "the export captures a table with a stored generated column, whose value 'pgoutput' sends \
         only from PostgreSQL 18 on.",
    ))
}

/// The stored generated columns of `tables`, as `schema.table.column`.
fn stored_generated(client: &mut Client, tables: &[PubTable]) -> Result<Vec<String>> {
    let mut named = Vec::new();
    let quoted: Vec<String> = tables.iter().map(PubTable::quoted).collect();
    let rows = client
        .query_typed(
            "SELECT t.name, a.attname::pg_catalog.text \
               FROM unnest($1::pg_catalog.text[]) AS t(name) \
               CROSS JOIN LATERAL (SELECT attname FROM pg_attribute \
                                    WHERE attrelid = to_regclass(t.name) AND attnum > 0 \
                                      AND attgenerated = 's' AND NOT attisdropped OFFSET 0) a",
            &[(&quoted, Type::TEXT_ARRAY)],
        )
        .pg()?;
    for row in &rows {
        let (of, column): (String, String) = (row.get(0), row.get(1));
        for (table, _) in tables.iter().zip(&quoted).filter(|(_, q)| **q == of) {
            named.push(format!("{}.{}.{column}", table.schema, table.table));
        }
    }
    named.sort();
    Ok(seeded!(
        "pgoutput-leaves-generated-columns-out",
        Vec::new(),
        named
    ))
}

/// Refuse to read `desired` through a publication that leaves the values of its stored generated columns out; `in_use` when a slot already holds changes without them.
fn refuse_unsent_columns(
    client: &mut Client,
    at: SlotRef<'_>,
    desired: &[PubTable],
    observed: &ObservedPublication,
    in_use: bool,
) -> Result<()> {
    if observed.generated {
        return Ok(());
    }
    let columns = stored_generated(client, desired)?;
    if columns.is_empty() {
        return Ok(());
    }
    let can_send = server_version_num(client)? >= GENERATED_FROM;
    Err(unsent_columns(at, &columns, can_send, in_use))
}

/// The refusal for stored generated `columns` the publication leaves out, on a server that `can_send` them or not.
fn unsent_columns(
    at: SlotRef<'_>,
    columns: &[String],
    can_send: bool,
    in_use: bool,
) -> anyhow::Error {
    let name = at.publication;
    let slot = at.slot;
    let change = format!(
        "`ALTER PUBLICATION {} SET ({SENDS_GENERATED})`",
        quoted_name(name)
    );
    let remedy = if in_use {
        let first = if can_send {
            format!("Run {change}")
        } else {
            "This server cannot send them to a 'pgoutput' slot (PostgreSQL 18 can), so rivet reads \
             such a table through a 'test_decoding' slot, which it creates by itself"
                .to_string()
        };
        format!(
            "{first}. The changes slot '{slot}' holds lack them: drop it \
             (`SELECT pg_drop_replication_slot('{slot}')`), then: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    } else {
        format!("Run {change}, then re-run; no slot was created.")
    };
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "pg cdc: publication '{name}' does not send the stored generated column(s) {}, so every \
             change would carry NULL there. {remedy}",
            columns.join(", "),
        ),
    )
}

/// Refuse to publish a table with no replica identity: PostgreSQL would then fail the application's UPDATE and DELETE on it.
fn refuse_keyless(client: &mut Client, tables: &[PubTable]) -> Result<()> {
    let quoted: Vec<String> = tables.iter().map(PubTable::quoted).collect();
    let mut why = Vec::new();
    for (table, image) in PgChangeStream::old_images_on(client, &quoted)? {
        if let OldImage::NoKey(cause) = image {
            let (cause, remedy) = no_old_key_cause(&table, cause);
            why.push(format!("table {table} {cause}. {remedy}"));
        }
    }
    if why.is_empty() {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "pg cdc: a new slot is read through a publication, and PostgreSQL refuses an application's \
         UPDATE and DELETE on a published table with no replica identity, so rivet does not publish one: {}. \
         Then re-run; nothing was created.",
        why.join("; ")
    )
}

/// What stopped the server from publishing, when `code` is something its operator can change.
fn why_not_published(code: &SqlState) -> Option<&'static str> {
    if *code == SqlState::INSUFFICIENT_PRIVILEGE {
        Some(
            "this account may not publish the captured tables (that takes CREATE on the database and ownership of each table)",
        )
    } else if *code == SqlState::READ_ONLY_SQL_TRANSACTION {
        Some("this server is read-only, so the publication has to be created on the primary")
    } else {
        None
    }
}

/// What rivet has to publish before it can read a stream: the statement, and the mark it leaves.
struct Pending {
    statement: String,
    /// The tables the statement names.
    tables: Vec<PubTable>,
    mark: Mark,
    /// The statement creates the publication rather than adding to it.
    creates: bool,
}

impl Pending {
    /// Create publication `name` over `tables` for `slot` on a server of `version`.
    fn create(name: &str, slot: &str, tables: Vec<PubTable>, version: i32) -> Self {
        let mark = Mark {
            slot: slot.to_string(),
            tables: Vec::new(),
        };
        Self {
            statement: create_statement(name, &tables, version),
            mark: mark.with(&tables),
            tables,
            creates: true,
        }
    }

    /// Add `tables` to publication `name`, which bears `mark`.
    fn add(name: &str, mark: Mark, tables: Vec<PubTable>) -> Self {
        Self {
            statement: add_statement(name, &tables),
            mark: mark.with(&tables),
            tables,
            creates: false,
        }
    }

    /// The refusal when the server does not let rivet run the statement; `said` is the server's reason.
    fn refused(&self, name: &str, why: &str, said: &str) -> anyhow::Error {
        crate::error::coded(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            format!(
                "pg cdc: the stream is read through publication '{name}', and {why}: {said}. \
                 Have an account that may run `{}`, then re-run.",
                self.statement
            ),
        )
    }

    /// Run the statement and write the mark, in one transaction; a refusal for want of rights names the statement.
    fn publish(&self, client: &mut Client, name: &str) -> Result<()> {
        let both = format!("{}; {}", self.statement, self.mark.statement(name));
        let Err(e) = client.batch_execute(&both) else {
            return Ok(());
        };
        let Some(why) = e.code().and_then(why_not_published) else {
            return Err(anyhow::Error::met(
                &codes::SOURCE_QUERY_FAILED,
                &POSTGRES,
                e,
            ));
        };
        let said = e
            .as_db_error()
            .map_or_else(|| e.to_string(), |d| d.message().to_string());
        Err(self.refused(name, why, &said))
    }

    /// Refuse what the catalog already says the server will not let this account publish; writes nothing.
    fn rehearse(&self, client: &mut Client, name: &str) -> Result<()> {
        let quoted: Vec<String> = self.tables.iter().map(PubTable::quoted).collect();
        let row = client.query_one(
            "SELECT CASE \
                WHEN current_setting('transaction_read_only')::pg_catalog.bool THEN '25006' \
                WHEN $2 AND NOT has_database_privilege(current_database(), 'CREATE') THEN '42501' \
                WHEN NOT $2 AND NOT (SELECT pg_has_role(pubowner, 'USAGE') FROM pg_publication WHERE pubname = $1) THEN '42501' \
                WHEN o.names IS NOT NULL THEN '42501' END, \
                CASE \
                WHEN current_setting('transaction_read_only')::pg_catalog.bool THEN 'the session is read-only' \
                WHEN $2 AND NOT has_database_privilege(current_database(), 'CREATE') \
                  THEN 'no CREATE on database ' || current_database() \
                WHEN o.names IS NOT NULL THEN 'not the owner of ' || o.names \
                ELSE 'not the owner of publication ' || $1 END \
             FROM (SELECT string_agg(t.name, ', ') AS names \
                     FROM unnest($3::pg_catalog.text[]) AS t(name) \
                     JOIN pg_class c ON c.oid = to_regclass(t.name) \
                    WHERE NOT pg_has_role(c.relowner, 'USAGE')) o",
            &[&name, &self.creates, &quoted],
        ).pg()?;
        let (code, said): (Option<String>, String) = (row.get(0), row.get(1));
        let why = code.and_then(|c| why_not_published(&SqlState::from_code(&c)));
        why.map_or(Ok(()), |why| Err(self.refused(name, why, &said)))
    }
}

/// What a slot about to be created still needs published, `None` when its publication carries the tables; refused when it cannot.
fn pending_for_a_new_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<Option<Pending>> {
    let name = at.publication;
    let desired = resolve_tables(client, at.tables, names)?;
    let Some(observed) = observe(client, name)? else {
        refuse_keyless(client, &desired)?;
        let version = server_version_num(client)?;
        return Ok(Some(Pending::create(name, at.slot, desired, version)));
    };
    refuse_unsent_columns(client, at, &desired, &observed, false)?;
    let short = shortfall(&desired, &observed);
    if let Some(mark) = observed.ours
        && short.narrows.is_empty()
        && !short.lacks.is_empty()
    {
        refuse_keyless(client, &short.lacks)?;
        return Ok(Some(Pending::add(name, mark, short.lacks)));
    }
    refuse_shortfall(name, &short)?;
    Ok(None)
}

/// Make the publication of a slot about to be created carry `tables`; `true` when this call created it.
pub(crate) fn publish_for_a_new_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<bool> {
    let Some(pending) = pending_for_a_new_slot(client, at, names)? else {
        return Ok(false);
    };
    pending.publish(client, at.publication)?;
    Ok(pending.creates)
}

/// Refuse what [`publish_for_a_new_slot`] would be refused; writes nothing.
pub(crate) fn rehearse_for_a_new_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<()> {
    match pending_for_a_new_slot(client, at, names)? {
        Some(pending) => pending.rehearse(client, at.publication),
        None => Ok(()),
    }
}

/// What the publication of an existing slot still lacks, `None` when it carries the tables; refused when it cannot.
fn pending_for_a_slot_in_use(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<Option<Pending>> {
    let name = at.publication;
    let desired = resolve_tables(client, at.tables, names)?;
    let Some(observed) = observe(client, name)? else {
        return Err(absent(name, &desired, server_version_num(client)?));
    };
    refuse_unsent_columns(client, at, &desired, &observed, true)?;
    let short = shortfall(&desired, &observed);
    if let Some(mark) = observed.ours
        && short.narrows.is_empty()
        && !short.lacks.is_empty()
    {
        let mut lacking = short.lacks.iter().map(PubTable::plain);
        if let Some(gone) = lacking.find(|t| mark.tables.contains(t)) {
            return Err(left_the_publication(at, &gone));
        }
        refuse_keyless(client, &short.lacks)?;
        return Ok(Some(Pending::add(name, mark, short.lacks)));
    }
    refuse_shortfall(name, &short)?;
    Ok(None)
}

/// Refuse a publication the stream of an existing slot cannot go on with; a table that is gone is left to the prerequisites, and whether a name it carries is still the table that was read to the number of the table.
pub(crate) fn refuse_a_short_publication(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<Evidence> {
    for table in at.tables {
        if names.of(client, table)?.elected.is_none() {
            return Ok(Evidence::Asked(Question::CdcPrerequisites, &[]));
        }
    }
    if let Some(pending) = pending_for_a_slot_in_use(client, at, names)? {
        pending.rehearse(client, at.publication)?;
    }
    Ok(Evidence::Asked(Question::SameTable, &[]))
}

/// Check that the publication of an existing slot carries `tables`, adding a table new to a publication of rivet's own.
pub(crate) fn publish_for_a_slot_in_use(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<()> {
    let name = at.publication;
    if let Some(pending) = pending_for_a_slot_in_use(client, at, names)? {
        pending.publish(client, name)?;
        let added: Vec<String> = pending.tables.iter().map(PubTable::plain).collect();
        log::warn!(target: "rivet::source::postgres::cdc",
            "pg cdc: added {} to publication '{name}'; changes written to it before now are not in this stream",
            added.join(", ")
        );
    }
    wait_for_older_writers(client, name, WRITER_WAIT)
}

/// Refuse when one of the `quoted` captured tables is no longer in the publication, asked between the reads of an unbounded stream.
pub(crate) fn refuse_a_table_that_left(
    client: &mut Client,
    at: SlotRef<'_>,
    quoted: &[String],
) -> Result<()> {
    let left = client.query_typed_opt(
        "SELECT t.name FROM unnest($2::pg_catalog.text[]) AS t(name) \
          WHERE NOT EXISTS (SELECT 1 FROM pg_publication_tables pt \
                              JOIN pg_namespace n ON n.nspname = pt.schemaname \
                              JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename \
                             WHERE pt.pubname = $1 AND c.oid = to_regclass(t.name)) \
          LIMIT 1",
        &[(&at.publication, Type::NAME), (&quoted, Type::TEXT_ARRAY)],
    ).pg()?;
    match left {
        Some(row) => Err(left_the_publication(at, row.get(0))),
        None => Ok(()),
    }
}

/// The refusal for a `pgoutput` slot whose publication does not exist.
fn absent(name: &str, desired: &[PubTable], version: i32) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "pg cdc: publication '{name}' does not exist, and a 'pgoutput' slot is read through one. \
             Set `cdc.publication` to the publication the slot was made for. A publication created now \
             (`{}`) covers only later changes, so it needs a new slot too.",
            create_statement(name, desired, version)
        ),
    )
}

/// The refusal for a captured table that was published and is not any more: its changes since then are not in the stream.
fn left_the_publication(at: SlotRef<'_>, table: &str) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::log_gap(format!(
        "pg cdc: table {table} was in publication '{}' and has left it (a table dropped and \
         created again leaves its publications, as does one taken out of them), so its \
         changes since then are not in this stream; nothing was acknowledged. First drop the slot \
         (`SELECT pg_drop_replication_slot('{}')`), then: {}",
        at.publication,
        at.slot,
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// Refuse a publication that would not send every change of the captured tables whole, naming what to change.
fn refuse_shortfall(name: &str, short: &Shortfall) -> Result<()> {
    let mut why = short.narrows.clone();
    let mut fix = Vec::new();
    if !short.lacks.is_empty() {
        let names: Vec<String> = short.lacks.iter().map(PubTable::plain).collect();
        why.push(format!("it lacks {}", names.join(", ")));
        fix.push(format!("`{}`", add_statement(name, &short.lacks)));
    }
    if !short.by_parent.is_empty() {
        let names: Vec<String> = short.by_parent.iter().map(PubTable::plain).collect();
        why.push(format!(
            "it carries {} only through the partitioned table above it, so rows written while a partition is detached would be sent to nobody",
            names.join(", ")
        ));
        fix.push(format!("`{}`", add_statement(name, &short.by_parent)));
    }
    if why.is_empty() {
        return Ok(());
    }
    if !short.narrows.is_empty() {
        fix.push(format!(
            "`ALTER PUBLICATION {} SET (publish = 'insert, update, delete, truncate')` and a member without a column list or row filter",
            quoted_name(name)
        ));
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "pg cdc: publication '{name}' does not send every change of the captured tables: {}. \
         rivet does not alter a publication it did not create. It needs {}. Changes written before \
         that are not in this stream: if it has captured those tables already, re-baseline them.",
        why.join("; "),
        fix.join(", and ")
    )
}

/// How long the open waits for transactions older than the publication's last change.
pub(crate) const WRITER_WAIT: std::time::Duration = std::time::Duration::from_secs(300);

/// The query for the transactions (`x`) that made the publication named `$1` and each of its members.
pub(crate) fn changed_by(client: &mut Client) -> Result<String> {
    let member = |table: &str, of: &str| {
        format!(
            " UNION ALL SELECT m.xmin FROM {table} m JOIN pg_publication p ON p.oid = m.{of} WHERE p.pubname = $1"
        )
    };
    let mut sql = "SELECT p.xmin AS x FROM pg_publication p WHERE p.pubname = $1".to_string();
    sql.push_str(&member("pg_publication_rel", "prpubid"));
    if server_version_num(client)? >= NARROWED_FROM {
        sql.push_str(&member("pg_publication_namespace", "pnpubid"));
    }
    Ok(sql)
}

/// Wait until every transaction that was open when the publication last changed has ended: its rows are sent to nobody and a baseline read now would miss them.
pub(crate) fn wait_for_older_writers(
    client: &mut Client,
    name: &str,
    at_most: std::time::Duration,
) -> Result<()> {
    let sql = format!(
        "SELECT coalesce(bool_and(age(m.x) > age(pg_snapshot_xmin(pg_current_snapshot())::pg_catalog.xid)), true) \
           FROM ({}) m",
        changed_by(client)?
    );
    let since = std::time::Instant::now();
    let mut said = false;
    loop {
        let settled: bool = client
            .query_typed_one(&sql, &[(&name, Type::NAME)])
            .pg()?
            .get(0);
        if settled {
            return Ok(());
        }
        if since.elapsed() > at_most {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_PREREQUISITE,
                "pg cdc: a transaction that was open when publication '{name}' last changed is still open, \
                 and the rows it wrote to a table added then would reach neither the stream nor a baseline. \
                 End it (`SELECT pid, xact_start, query FROM pg_stat_activity WHERE backend_xid IS NOT NULL ORDER BY xact_start`), \
                 then re-run."
            );
        }
        if !said {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: publication '{name}' changed while transactions were open; waiting for them to end"
            );
            said = true;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

/// Drop the publications rivet created for `slot`.
pub(crate) fn drop_ours(client: &mut Client, slot: &str) -> Result<()> {
    let rows = client.query(
        "SELECT pubname::pg_catalog.text, obj_description(oid, 'pg_publication') FROM pg_publication",
        &[],
    ).pg()?;
    for row in rows {
        if Mark::read(row.get(1)).is_some_and(|m| m.slot == slot) {
            let statement = format!("DROP PUBLICATION {}", quoted_name(row.get(0)));
            client
                .batch_execute(&statement)
                .pg()
                .with_context(|| format!("`{statement}` failed"))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::pgoutput_stream::SlotRef;
    use crate::source::postgres::publication::{
        Carried, Mark, OURS, ObservedPublication, Pending, PubTable, Shortfall, add_statement,
        create_statement, refuse_shortfall, server_version_num, shortfall, unsent_columns,
        why_not_published,
    };
    use postgres::error::SqlState;

    fn t(schema: &str, table: &str) -> PubTable {
        PubTable {
            schema: schema.into(),
            table: table.into(),
        }
    }

    fn seen(tables: Vec<PubTable>) -> ObservedPublication {
        ObservedPublication {
            every_operation: true,
            generated: false,
            ours: None,
            carried: tables
                .into_iter()
                .map(|table| Carried {
                    table,
                    some_columns: false,
                    some_rows: false,
                    by_parent: false,
                })
                .collect(),
        }
    }

    /// The version is the number the server states, and one it states no number for is taken as the oldest.
    #[test]
    fn the_version_is_the_number_the_server_states() {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server};
        for (stated, version) in [("160004", 160_004), ("120022", 120_022), ("devel", 0)] {
            let (url, _queries) = answering_server(Answer::Rows(1, vec![vec![Some(stated)]]));
            let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
            assert_eq!(server_version_num(&mut client).unwrap(), version);
        }
    }

    /// Members in any order, and members nobody captures, leave nothing short.
    #[test]
    fn a_wider_publication_in_any_order_is_enough() {
        let want = [t("public", "a"), t("public", "b")];
        let have = seen(vec![t("public", "z"), t("public", "b"), t("public", "a")]);
        assert_eq!(shortfall(&want, &have), Shortfall::default());
    }

    /// Each way a change would not arrive whole is named: a missing table, an operation, a column list, a row filter.
    #[test]
    fn every_way_a_change_would_not_arrive_whole_is_named() {
        let want = [t("public", "a"), t("public", "b"), t("other", "a")];
        let mut have = seen(vec![t("public", "a"), t("public", "b")]);
        have.every_operation = false;
        have.carried[0].some_columns = true;
        have.carried[1].some_rows = true;
        have.carried[1].by_parent = true;
        let short = shortfall(&want, &have);
        assert_eq!(short.lacks, vec![t("other", "a")]);
        assert_eq!(short.by_parent, vec![t("public", "b")]);
        assert_eq!(
            short.narrows,
            vec![
                "it does not publish insert, update, delete and truncate",
                "it sends only some columns of public.a",
                "it sends only some rows of public.b",
            ]
        );
    }

    /// The statements quote every identifier and leave inheritance children out.
    #[test]
    fn the_statements_quote_names_and_leave_children_out() {
        let tables = [t("my\"s", "Ord"), t("public", "b")];
        assert_eq!(
            create_statement("p\"1", &tables, 170_009),
            "CREATE PUBLICATION \"p\"\"1\" FOR TABLE ONLY \"my\"\"s\".\"Ord\", ONLY \"public\".\"b\""
        );
        assert_eq!(
            create_statement("p", &tables[1..], 180_000),
            "CREATE PUBLICATION \"p\" FOR TABLE ONLY \"public\".\"b\" WITH (publish_generated_columns = stored)"
        );
        assert_eq!(
            add_statement("p", &tables[1..]),
            "ALTER PUBLICATION \"p\" ADD TABLE ONLY \"public\".\"b\""
        );
    }

    /// A mark reads back as written, names each table once, and another tool's comment is no mark.
    #[test]
    fn a_mark_reads_back_and_a_foreign_comment_is_none() {
        let mark = Mark {
            slot: "s".into(),
            tables: vec!["public.a".into()],
        };
        let mark = mark.with(&[t("public", "a"), t("public", "b")]);
        assert_eq!(mark.tables, vec!["public.a", "public.b"]);
        let text = format!("{OURS}{}", serde_json::json!([mark.slot, mark.tables]));
        assert_eq!(Mark::read(Some(&text)), Some(mark));
        for other in [None, Some("nightly sync"), Some(OURS)] {
            assert_eq!(Mark::read(other), None);
        }
    }

    /// A refusal names the cause, what the publication needs, and that earlier changes are not in the stream.
    #[test]
    fn a_shortfall_refusal_names_the_cause_and_the_statement() {
        let short = Shortfall {
            lacks: vec![t("public", "a")],
            by_parent: vec![t("public", "p1")],
            narrows: Vec::new(),
        };
        let err = refuse_shortfall("p", &short).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        let text = format!("{err:#}");
        for part in [
            "it lacks public.a",
            "`ALTER PUBLICATION \"p\" ADD TABLE ONLY \"public\".\"a\"`",
            "it carries public.p1 only through the partitioned table above it",
            "`ALTER PUBLICATION \"p\" ADD TABLE ONLY \"public\".\"p1\"`",
            "re-baseline",
        ] {
            assert!(text.contains(part), "{part} missing from {text}");
        }
        assert!(!text.contains("SET (publish"), "nothing narrows it: {text}");
        let narrowed = Shortfall {
            narrows: vec!["it does not publish every operation".to_string()],
            ..Shortfall::default()
        };
        let text = format!("{:#}", refuse_shortfall("p", &narrowed).unwrap_err());
        assert!(text.contains("SET (publish"), "{text}");
        assert!(refuse_shortfall("p", &Shortfall::default()).is_ok());
    }

    /// A publication that leaves generated values out is refused with the statement that adds them, or with a new slot where the server has none.
    #[test]
    fn unsent_generated_columns_are_refused_with_the_way_out() {
        let at = SlotRef::from("s");
        let said = |can_send, in_use| {
            let e = unsent_columns(at, &["public.a.x".to_string()], can_send, in_use);
            crate::error::assert_coded(&e, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
            format!("{e:#}")
        };
        let alter = "`ALTER PUBLICATION \"s\" SET (publish_generated_columns = stored)`";
        let fresh = said(true, false);
        assert!(
            fresh.contains("public.a.x") && fresh.contains(alter),
            "{fresh}"
        );
        assert!(!fresh.contains("Re-baseline"), "{fresh}");
        let held = said(true, true);
        assert!(
            held.contains(alter) && held.contains("Re-baseline"),
            "{held}"
        );
        let old = said(false, true);
        assert!(!old.contains("ALTER PUBLICATION"), "{old}");
        assert!(
            old.contains("pg_drop_replication_slot('s')") && old.contains("'test_decoding' slot"),
            "{old}"
        );
    }

    /// What is left to publish names its own statement in the refusal, and marks the tables it adds beside those already there.
    #[test]
    fn what_is_left_to_publish_names_its_statement_and_marks_its_tables() {
        let table = |t: &str| PubTable {
            schema: "public".to_string(),
            table: t.to_string(),
        };
        let new = Pending::create("p", "s", vec![table("a")], 170_000);
        assert!(new.creates);
        assert_eq!(new.mark.slot, "s");
        assert_eq!(new.mark.tables, ["public.a"]);
        let grown = Pending::add("p", new.mark, vec![table("b")]);
        assert!(!grown.creates);
        assert_eq!(grown.mark.tables, ["public.a", "public.b"]);
        let refused = grown.refused("p", "why", "said");
        assert_eq!(
            crate::error::code_of(&refused),
            Some(crate::error::codes::SOURCE_CDC_PREREQUISITE)
        );
        let refused = format!("{refused:#}");
        for part in [
            "why: said",
            "`ALTER PUBLICATION \"p\" ADD TABLE ONLY \"public\".\"b\"`",
        ] {
            assert!(refused.contains(part), "{part} missing from {refused}");
        }
    }

    /// Only a missing right and a read-only server are said to the operator as such.
    #[test]
    fn a_failed_publication_is_explained_only_when_the_operator_can_help() {
        let told = |code: SqlState| why_not_published(&code);
        assert!(told(SqlState::INSUFFICIENT_PRIVILEGE).is_some_and(|w| w.contains("ownership")));
        assert!(told(SqlState::READ_ONLY_SQL_TRANSACTION).is_some_and(|w| w.contains("primary")));
        assert_eq!(told(SqlState::SYNTAX_ERROR), None);
    }
}
