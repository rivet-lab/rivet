//! SQL Server CDC adapter — `cdc.*` change-table poll → canonical [`cdc::ChangeEvent`].

use crate::config::load::KeyedTable;
use crate::error::codes;
use crate::mssql::errors::{MSSQL, Ms as _, text_refused};
use crate::mssql::variant_key::{
    KeyTypesSeen, Layout, StreamKeys, VariantKeys, held_types_sql, layout_sql,
};
use anyhow::OrCode as _;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use serde_json::json;
use tiberius::{ColumnData, Row};

use crate::config::TlsConfig;
use crate::error::Result;
use crate::mssql::arrow_convert;
use crate::mssql::arrow_convert::{
    cell_text, has_no_delete_image, numeric_to_decimal_string, renders_as_text, utf8_is_rendered,
};
use crate::mssql::capture_lag::{Column, STEP, STEPS, Types, types_sql};
use crate::mssql::computed_columns::{self, Captured};
use crate::mssql::instance_catalog::{
    all_changes, all_rows, captured_names, each_row, first_rows, literal,
};
use crate::mssql::partition_switch::{
    RecordedDdl, first_switch, history_sql, is_denied, refusal, unread_warning,
};
use crate::mssql::{MssqlClient, MssqlSource};
use crate::source::cdc::checkpoint_identity::IdentityVerdict;
use crate::source::cdc::tx_buffer::{Committed, TxBuffer};
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::{
    ChangeEvent, ChangeOp, ChangeStream, DrainMode, Position, with_setup_hint,
};
use crate::source::engine_interface::{SourceLink, UnresolvedCapture};
use crate::types::hex_bytes;

/// What a SQL Server change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const MSSQL_CDC_HINT: &str = "if this is a permissions/setup error: SQL Server CDC must be enabled on the table (sys.sp_cdc_enable_table) with SQL Server Agent running, and the reader needs SELECT on the cdc schema — see the 'SQL Server — CDC change tables' section of docs/reference/cdc.md";

/// How a SQL Server poll batch buffer is named to the operator.
pub(crate) const TX_TERMS: crate::source::cdc::tx_buffer::TxTerms =
    crate::source::cdc::tx_buffer::TxTerms {
        tag: "mssql",
        subject: "one poll batch (one or more transactions)",
        unit: "poll batch",
        label: "mssql-batch",
        repeats: "",
        head: crate::source::cdc::PORTION,
    };

/// The query for the table's columns the capture instance carries by name vs all it must carry, as `name:got/all`; `all` is the table's column count, or the readable count under `columns_from: grants`.
pub(super) fn row_image_sql(capture_instance: &str, readable: Option<usize>) -> String {
    let all = match readable {
        Some(n) => n.to_string(),
        None => "(SELECT COUNT(*) FROM sys.columns sc WHERE sc.object_id = @source)".into(),
    };
    if seeded!("mssql-catalog-read-joins-the-cdc-tables", true, false) {
        return format!(
            "SELECT t.name + ':' + CAST((SELECT COUNT(*) FROM sys.columns sc \
                 WHERE sc.object_id = t.object_id AND sc.name IN \
                   (SELECT cc.column_name FROM cdc.captured_columns cc \
                     WHERE cc.object_id = ct.object_id)) AS varchar(12)) + '/' + \
                 CAST((SELECT COUNT(*) FROM sys.columns sc \
                        WHERE sc.object_id = t.object_id) AS varchar(12)) \
             FROM cdc.change_tables ct JOIN sys.tables t ON t.object_id = ct.source_object_id \
             WHERE ct.capture_instance = {}",
            literal(capture_instance),
        );
    }
    let same = seeded!(
        "mssql-replaced-column-taken-for-the-captured-one",
        "",
        " AND c.column_id = sc.column_id"
    );
    let named = format!(
        "(SELECT COUNT(*) FROM sys.columns sc WHERE sc.object_id = @source \
          AND EXISTS (SELECT 1 FROM @captured c WHERE c.name = sc.name{same}))"
    );
    let carried = seeded!(
        "mssql-row-image-counts-columns",
        "(SELECT COUNT(*) FROM @captured)",
        named.as_str()
    );
    format!(
        "{} SELECT @table + ':' + CAST({carried} AS varchar(12)) + '/' + \
                CAST({all} AS varchar(12)) WHERE @table IS NOT NULL",
        captured_names(&literal(capture_instance)),
    )
}

/// The query for captured char/varchar/text columns whose codepage differs from the database's, as `schema.table.column`.
pub(super) fn lossy_columns_sql(capture_instance: &str) -> String {
    format!(
        "{} SELECT @schema + '.' + @table + '.' + sc.name \
         FROM sys.columns sc \
         WHERE sc.object_id = @source AND sc.name IN (SELECT name FROM @captured) \
           AND sc.system_type_id IN (35, 167, 175) \
           AND COLLATIONPROPERTY(sc.collation_name, 'CodePage') <> \
               COLLATIONPROPERTY(CONVERT(sysname, DATABASEPROPERTYEX(DB_NAME(), 'Collation')), 'CodePage')",
        captured_names(&literal(capture_instance)),
    )
}

/// Pure verdict half of [`row_image`]: `rows` are `name:got/all` column counts, `lossy` the columns the capture job stores in the database codepage, `grants` judges against the readable columns.
pub(crate) fn row_image_verdict(
    rows: &[String],
    lossy: &[String],
    grants: bool,
) -> crate::source::cdc::RowImage {
    use crate::source::cdc::RowImage;
    let short: Vec<String> = rows
        .iter()
        .filter_map(|r| {
            let (name, counts) = r.split_once(':')?;
            let (got, all) = counts.split_once('/')?;
            let (g, a) = (
                got.trim().parse::<i64>().ok()?,
                all.trim().parse::<i64>().ok()?,
            );
            (if grants { g != a } else { g < a })
                .then(|| format!("{name} ({got} of {all} columns)"))
        })
        .collect();
    if !lossy.is_empty() {
        return RowImage::Partial {
            why: format!(
                "the capture job stores every char/varchar/text column in the DATABASE codepage, \
                 so a character outside it is written to the change table as '?'. These columns \
                 use another codepage: {}. Change them to nvarchar (or give them the database \
                 collation), re-enable the capture instance and re-run",
                lossy.join(", ")
            ),
        };
    }
    if short.is_empty() {
        return RowImage::Whole;
    }
    if grants {
        return RowImage::Partial {
            why: format!(
                "the capture instance(s) for {} do not carry exactly the columns this account \
                 may SELECT under `columns_from: grants`. Create an instance over exactly the \
                 readable columns (sys.sp_cdc_enable_table @captured_column_list) and re-run",
                short.join(", ")
            ),
        };
    }
    RowImage::Partial {
        why: format!(
            "the capture instance(s) for {} do not carry every column of their table (a column \
             added after the instance was created, a column dropped and added again under its \
             name, or a PARTIAL @captured_column_list), so every \
             change event is missing those columns — the rows would be recorded as NULL rather \
             than as absent. Re-enable the table with the full column \
             list (omit @captured_column_list) and re-run",
            short.join(", ")
        ),
    }
}

/// The row-image verdict of a capture instance from the answers of `ask`, counting columns only when `count_columns`.
fn row_image_with(
    ask: &mut dyn FnMut(String) -> Result<Vec<String>>,
    capture_instance: &str,
    readable: Option<usize>,
    count_columns: bool,
) -> Result<crate::source::cdc::RowImage> {
    let mut answer = |sql: String| {
        let read = ask(sql);
        seeded!(
            "cdc-open-check-error-read-as-no",
            Ok(read.as_ref().map(Clone::clone).unwrap_or_default()),
            read
        )
    };
    let named = if count_columns {
        answer(row_image_sql(capture_instance, readable))?
    } else {
        Vec::new()
    };
    let lossy = answer(lossy_columns_sql(capture_instance))?;
    Ok(row_image_verdict(&named, &lossy, readable.is_some()))
}

/// The refusal of a partial row image from the answers of `ask`; the column count is asked unless `columns_from: grants` judges the readable columns instead.
fn refuse_partial_with(
    ask: &mut dyn FnMut(String) -> Result<Vec<String>>,
    capture_instance: &str,
    columns_from_grants: bool,
) -> Result<()> {
    crate::source::cdc::refuse_a_partial_image(
        crate::config::SourceType::Mssql,
        row_image_with(ask, capture_instance, None, !columns_from_grants)?,
    )
}

/// The types `sets` answers, refused when they name a computed column whose formula the login may not see.
fn seen_types(sets: &[Vec<Row>], relation: &Relation) -> Result<Types> {
    let types = types_in(sets);
    let hidden = types.captured.hidden();
    if hidden.is_empty() || seeded!("mssql-computed-column-read-as-stored", true, false) {
        return Ok(types);
    }
    Err(computed_columns::hidden_refusal(
        &relation.schema,
        &relation.table,
        &hidden,
    ))
}

/// What the server answered, `None` when `code` reads its error as a right the login lacks; any other failure stays one, with the setup hint.
fn unless_denied<T>(
    asked: tiberius::Result<T>,
    code: impl Fn(&tiberius::error::Error) -> Option<u32>,
) -> Result<Option<T>> {
    match asked {
        Ok(answer) => Ok(Some(answer)),
        Err(e) if is_denied(code(&e)) => Ok(None),
        Err(e) => Err(with_setup_hint(
            anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MSSQL, e),
            MSSQL_CDC_HINT,
        )),
    }
}

/// Refuse computed columns the login may not ask the server for; a login that may not read the capture catalog has none.
fn refuse_uncomputable(session: &mut MssqlSource, relation: &Relation) -> Result<()> {
    let ci = &relation.capture_instance;
    let Some(sets) = unless_denied(session.sets(&types_sql(ci)), tiberius::error::Error::code)?
    else {
        return refuse_unlisted_computed(session, relation);
    };
    let types = seen_types(&sets, relation)?;
    if types.captured.computed().is_empty() {
        return Ok(());
    }
    read_computed(
        session,
        relation,
        (&types.captured, &StreamKeys::default()),
        |columns| computed_columns::rehearsal_sql(ci, columns),
        drop,
    )
}

/// Refuse a table with computed columns when the login may not read which columns are captured.
fn refuse_unlisted_computed(session: &mut MssqlSource, relation: &Relation) -> Result<()> {
    let Relation { schema, table, .. } = relation;
    let computed = session.first_column(&computed_columns::of_table_sql(schema, table))?;
    if computed.is_empty() {
        return Ok(());
    }
    let names: Vec<&str> = computed.iter().map(String::as_str).collect();
    Err(computed_columns::hidden_refusal(schema, table, &names))
}

/// Refuse a capture instance the run's open refuses: an absent one, one of another table, one with a partial image or with computed columns the server will not compute for this login; asked before any baseline is written.
pub(crate) fn refuse_unmet_prerequisites(
    source: SourceLink<'_>,
    capture_instance: &str,
    tables: &[String],
    columns_from_grants: bool,
) -> Result<()> {
    let mut session = MssqlSource::lent(source)?;
    let relation = captured_relation(&mut session, capture_instance, tables)?;
    refuse_an_absent_table(&mut session, tables)?;
    refuse_partial_with(
        &mut |sql| session.first_column(&sql),
        capture_instance,
        columns_from_grants,
    )?;
    seeded!(
        "check-skips-the-right-to-read-the-log",
        Ok(()),
        refuse_an_unreadable_log(&mut session, capture_instance)
    )?;
    refuse_uncomputable(&mut session, &relation)?;
    session.leave(source);
    Ok(())
}

/// T-SQL: whether the login passes the gate of the capture instance `@P1`; it reads the two tables of the cdc schema a stream cannot do without.
const GATE_PASSED_SQL: &str = "SELECT CASE \
    WHEN IS_SRVROLEMEMBER('sysadmin') = 1 OR IS_MEMBER('db_owner') = 1 THEN 1 \
    WHEN ct.role_name IS NOT NULL AND ISNULL(IS_MEMBER(ct.role_name), 0) = 0 THEN 0 ELSE 1 END \
    FROM cdc.change_tables ct \
    WHERE ct.capture_instance = @P1 AND NOT EXISTS (SELECT TOP 0 1 FROM cdc.lsn_time_mapping)";

/// Refuse a login the server answers nothing about capture instance `ci`: without SELECT on the cdc schema, or outside the gating role.
fn refuse_an_unreadable_log(session: &mut MssqlSource, ci: &str) -> Result<()> {
    let (rt, client) = session.session()?;
    let refused =
        |said: &str| crate::source::cdc::log_unreadable("sqlserver", said, MSSQL_CDC_HINT);
    let asked = rt.block_on(async {
        client
            .query(GATE_PASSED_SQL, &[&ci])
            .await?
            .into_row()
            .await
    });
    match asked {
        Ok(row) if row.as_ref().and_then(|r| r.get::<i32, _>(0)) == Some(0) => {
            Err(refused(&format!(
                "it is outside the gating role of capture instance '{ci}' (cdc.change_tables.role_name)"
            )))
        }
        Ok(_) => Ok(()),
        Err(e) if is_denied(e.code()) => Err(refused(&e.to_string())),
        Err(e) => Err(anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MSSQL, e)),
    }
}

/// Build one poll's T-SQL.
struct Poll<'a> {
    /// The capture instance whose change function is read.
    ci: &'a str,
    /// The select list of the read.
    columns: &'a str,
    /// SQL expression yielding `@from` — the position to read AFTER.
    from_expr: &'a str,
    /// Row cap for one batch (`TOP (n)`).
    batch: i64,
    /// `Some(hex)` pins `@max` at the open-time LSN (a bounded drain).
    bound: Option<&'a str>,
}

/// The user error number `fill_sql` THROWs when the resume position fell below retention.
const RETENTION_GAP_ERROR: u32 = 51000;

/// Whether a server error number is `fill_sql`'s retention-gap THROW.
fn is_retention_gap(server_code: Option<u32>) -> bool {
    server_code == Some(RETENTION_GAP_ERROR)
}

/// The expression of the first position after the hex LSN `lsn`.
fn after(lsn: &str) -> String {
    format!("sys.fn_cdc_increment_lsn(0x{lsn})")
}

/// The T-SQL that declares the position a poll reads from and the lowest one the capture instance holds.
fn poll_floor(ci: &str, from_expr: &str) -> String {
    format!(
        "DECLARE @from binary(10) = {from_expr}; \
         DECLARE @min binary(10) = (SELECT start_lsn FROM cdc.change_tables \
             WHERE capture_instance = {});",
        literal(ci)
    )
}

/// The T-SQL that stops a poll from below the lowest position the capture instance holds.
fn refuse_below_floor() -> String {
    let recover = crate::source::cdc::checkpoint_identity::RECOVER.replace('\'', "''");
    format!(
        "IF @from IS NOT NULL AND @min IS NOT NULL AND @from < @min \
            THROW {RETENTION_GAP_ERROR}, 'rivet cdc: the resume position is older than the SQL Server \
CDC change-table retention (the cleanup job removed it). Resuming would silently skip changes. {recover}', 1;"
    )
}

/// The rows of the answer of [`types_sql`], whichever of its reads gave them.
fn types_in(sets: &[Vec<Row>]) -> Types {
    let rows: Vec<Column> = sets
        .iter()
        .flatten()
        .filter_map(|r| {
            let text = |i: usize| r.get::<&str, _>(i).map(str::to_string);
            Some(Column {
                side: text(0)?,
                name: text(1)?,
                id: r.get(2)?,
                system_type: r.get(3)?,
                spelled: text(4)?,
            })
        })
        .collect();
    Types::of(&rows)
}

/// How a stream leaves a captured text behind: the change table keeps the old value, so correcting the row is not enough.
fn captured_text_remedy() -> String {
    format!(
        "Correct the value at the source. The change table still holds the old one: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// A failed poll: a position below retention or a text no encoding reads by its own code, anything else with the setup hint.
fn poll_failure(e: tiberius::error::Error) -> anyhow::Error {
    if is_retention_gap(e.code()) {
        return crate::error::CodedError::new(codes::SOURCE_CDC_LOG_GAP, e.to_string()).into();
    }
    text_refused(
        codes::SOURCE_CDC_CELL_UNSUPPORTED,
        |_| captured_text_remedy(),
        e,
    )
    .unwrap_or_else(|e| {
        with_setup_hint(
            anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MSSQL, e),
            MSSQL_CDC_HINT,
        )
    })
}

/// Whether `failure` is of the formulas of `computed`: it does not pass by itself, and the same read succeeds without them.
fn formula_at_fault(
    computed: &[&str],
    failure: &anyhow::Error,
    reads_without: impl FnOnce() -> bool,
) -> bool {
    !computed.is_empty() && !crate::error::retry::is_transient(failure) && reads_without()
}

/// Hand `each` the rows of the read `sql_of` gives for a select list, with the computed columns of `captured` in it; when only that list fails, the formulas are refused with the server's words.
fn read_computed(
    session: &mut MssqlSource,
    relation: &Relation,
    (captured, keys): (&Captured, &StreamKeys),
    sql_of: impl Fn(&str) -> String,
    each: impl FnMut(Option<Row>),
) -> Result<()> {
    let columns = keys.with_types(&captured.select_list(), |key| captured.value_of(key));
    let (server, failure) = match session.stream(&sql_of(&columns), each) {
        Ok(()) => return Ok(()),
        Err(e) => (e.to_string(), poll_failure(e)),
    };
    let computed = captured.computed();
    if !formula_at_fault(&computed, &failure, || {
        session.stream(&sql_of("*"), drop).is_ok()
    }) {
        return Err(failure);
    }
    let Relation { schema, table, .. } = relation;
    Err(computed_columns::formula_refusal(
        schema, table, &computed, &server,
    ))
}

fn fill_sql(p: Poll<'_>) -> String {
    let Poll {
        ci,
        columns,
        from_expr,
        batch,
        bound,
    } = p;
    let max_expr = match bound {
        Some(hex) => format!("0x{hex}"),
        None => "sys.fn_cdc_get_max_lsn()".to_string(),
    };
    let changes = all_changes(ci);
    let floor = poll_floor(ci, from_expr);
    let refuse = refuse_below_floor();
    let lift = seeded!(
        "position-below-log-start-moved-up",
        "IF @from IS NOT NULL AND @min IS NOT NULL AND @from < @min SET @from = @min; ",
        ""
    );
    format!(
        "{floor} DECLARE @max binary(10) = {max_expr}; \
         {lift}{refuse} \
         DECLARE @to binary(10) = NULL; \
         IF @from IS NOT NULL AND @max IS NOT NULL AND @from <= @max \
            SELECT @to = MAX(s) FROM (SELECT TOP ({batch}) __$start_lsn AS s \
                FROM {changes}(@from, @max, N'all') \
                ORDER BY __$start_lsn) q; \
         IF @to IS NOT NULL \
            SELECT {columns} FROM {changes}(@from, @to, N'all') \
            ORDER BY __$start_lsn, __$seqval;"
    )
}

/// Connection parameters for a SQL Server CDC poll stream.
#[derive(Debug)]
pub(crate) struct Resume {
    /// Hex LSN to read after, or `None` for "from the change table's min".
    pub from_lsn: Option<String>,
    /// The database identity the checkpoint recorded, when it recorded one.
    pub(crate) identity: Option<DbIdentity>,
}

/// A database's log lineage: `family_guid` names the database, `recovery_fork_guid` the history since its last restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DbIdentity {
    pub family: String,
    pub fork: String,
}

impl DbIdentity {
    /// Read from a checkpoint's JSON; `None` when it predates identity recording.
    fn from_checkpoint(pos: &crate::source::cdc::Position) -> Option<Self> {
        let get = |k| pos.0.get(k).and_then(|v| v.as_str()).map(str::to_string);
        Some(Self {
            family: get("family_guid")?,
            fork: get("recovery_fork_guid")?,
        })
    }
}

/// Judge a resume: another database's LSNs, or a log rewound by a restore, are refused.
pub(crate) fn identity_verdict(
    checkpoint: Option<&DbIdentity>,
    server: Option<&DbIdentity>,
) -> IdentityVerdict {
    match (checkpoint, server) {
        (None, _) => IdentityVerdict::Unverifiable(
            "mssql cdc: this checkpoint carries no database identity (it predates rivet \
             recording one), so rivet cannot confirm it belongs to this database. LSNs are \
             positions in ONE database's log; if the source moved, resuming skips changes."
                .into(),
        ),
        (Some(_), None) => IdentityVerdict::Unverifiable(
            "mssql cdc: this login cannot read sys.database_recovery_status for the \
             database, so rivet cannot confirm the checkpoint belongs to it."
                .into(),
        ),
        (Some(c), Some(s)) if c.family != s.family => IdentityVerdict::Foreign(format!(
            "mssql cdc: this checkpoint was written against a different database (family \
             {}, the connection's is {}). LSNs are positions in one database's log: \
             resuming here would start at an arbitrary point in another log and skip \
             whatever lies below it, silently.",
            c.family, s.family
        )),
        (Some(c), Some(s)) if c.fork != s.fork => IdentityVerdict::Foreign(format!(
            "mssql cdc: this database was restored from a backup since the checkpoint was \
             written (recovery fork {} is now {}). The log was rewound: changes the \
             checkpoint already covers may no longer exist in the source, and the \
             destination still holds them.",
            c.fork, s.fork
        )),
        _ => IdentityVerdict::Ok,
    }
}

/// The connected database's identity, or `None` when the login cannot see it.
async fn db_identity(client: &mut MssqlClient) -> Result<Option<DbIdentity>> {
    let row = client
        .query(
            "SELECT CONVERT(varchar(36), family_guid), CONVERT(varchar(36), recovery_fork_guid) \
             FROM sys.database_recovery_status WHERE database_id = DB_ID()",
            &[],
        )
        .await
        .ms()?
        .into_row()
        .await
        .ms()?;
    Ok(row.and_then(|r| {
        Some(DbIdentity {
            family: r.get::<&str, _>(0)?.to_string(),
            fork: r.get::<&str, _>(1)?.to_string(),
        })
    }))
}

/// `position` with the database identity added, as a checkpoint records it.
fn with_identity(
    position: &crate::source::cdc::Position,
    id: Option<&DbIdentity>,
) -> crate::source::cdc::Position {
    let mut v = position.json().clone();
    if let (Some(id), Some(o)) = (id, v.as_object_mut()) {
        o.insert("family_guid".into(), id.family.clone().into());
        o.insert("recovery_fork_guid".into(), id.fork.clone().into());
    }
    crate::source::cdc::Position::new(v)
}

/// Read a resume position out of a checkpoint that has already PARSED.
pub(crate) fn resume_from_checkpoint(
    pos: Option<&crate::source::cdc::Position>,
    path: &str,
) -> Result<Resume> {
    let pos = seeded!(
        "cdc-hollow-checkpoint-read-as-absent",
        pos.filter(|p| p.0.get("lsn").is_some()),
        pos
    );
    let Some(pos) = pos else {
        return Ok(Resume {
            from_lsn: None,
            identity: None,
        });
    };
    let from_lsn = pos
        .0
        .get("lsn")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            crate::error::CodedError::new(
                crate::error::codes::SOURCE_CDC_CHECKPOINT_INVALID,
                format!(
                    "checkpoint '{path}' parses as JSON but carries no 'lsn' — refusing to treat \
                     it as absent, which would re-read and re-deliver the ENTIRE retained change \
                     table from fn_cdc_get_min_lsn under a successful exit. Restore the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            )
        })?
        .to_string();
    Ok(Resume {
        from_lsn: Some(from_lsn),
        identity: DbIdentity::from_checkpoint(pos),
    })
}

pub(crate) struct MssqlCdcConfig {
    /// CDC capture instance, e.g.
    pub capture_instance: String,
    /// Resume LSN — the hex of the last durably-written `__$start_lsn`.
    pub from_lsn: Option<String>,
    /// The identity the checkpoint recorded; checked against the server at open.
    pub checkpoint_identity: Option<DbIdentity>,
}

impl MssqlCdcConfig {
    /// The parameters of a stream of `capture_instance` from `resume`.
    fn of(capture_instance: &str, resume: Resume) -> Self {
        Self {
            capture_instance: capture_instance.to_string(),
            from_lsn: resume.from_lsn,
            checkpoint_identity: resume.identity,
        }
    }
}

/// The relation every table of `export` reads at its baseline: the source object of `capture_instance`, refused when it names another table.
pub(crate) fn capture_instance_reads(
    source: SourceLink<'_>,
    export: &str,
    tables: &[String],
    ci: &str,
) -> Result<std::collections::HashMap<String, String>> {
    let Some((schema, table)) = source_object_of(source, ci)? else {
        if seeded!("cdc-table-not-checked-at-open", true, false) {
            return Ok(std::collections::HashMap::new());
        }
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "sqlserver cdc: export '{}' names capture instance '{ci}', which \
             `cdc.change_tables` does not know. Enable CDC on the table \
             (`sys.sp_cdc_enable_table`) or fix the name — continuing would \
             snapshot whatever `{}` resolves to in the connection's default \
             schema and record that as this table's baseline.",
            export,
            tables.first().map(String::as_str).unwrap_or("the table"),
        );
    };
    for t in tables {
        if crate::source::cdc::sink::table_matches(
            crate::config::SourceType::Mssql,
            t,
            &schema,
            &table,
        ) {
            continue;
        }
        return Err(capture_instance_mismatch(export, t, ci, &schema, &table));
    }
    let read = format!("{schema}.{table}");
    Ok(tables
        .iter()
        .map(|t| {
            let from = seeded!("cdc-table-name-read-as-written", t.clone(), read.clone());
            (t.clone(), from)
        })
        .collect())
}

/// The refusal of a stream whose capture instance the database no longer has.
fn capture_instance_absent(ci: &str, tables: &[String]) -> anyhow::Error {
    let of = tables
        .first()
        .map_or_else(String::new, |t| format!(" of table `{t}`"));
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "sqlserver cdc: capture instance '{ci}'{of} is not in `cdc.change_tables`, so no \
             change can be read. Enable CDC on the table (`sys.sp_cdc_enable_table`), or fix \
             `capture_instance:` in the export, then re-run. Dropping a table, or disabling CDC \
             on it, removes its capture instance with every change it held: if the table was \
             dropped, take it out of the config: the rows it had stay in the destination until \
             you delete them there; if it is still there, enable CDC again, and the next run says \
             how to re-baseline the stream."
        ),
    )
}

/// Why the server refused a read.
#[derive(Debug, PartialEq, Eq)]
enum ReadRefusal {
    /// An object the statement names does not exist (Msg 208).
    NoObject,
    /// The login may not read it.
    Denied,
    /// Anything else, a lost connection among it.
    Other,
}

impl ReadRefusal {
    /// The refusal behind the server's error number `code`.
    fn of(code: Option<u32>) -> Self {
        match code {
            Some(208) => Self::NoObject,
            code if is_denied(code) => Self::Denied,
            _ => Self::Other,
        }
    }
}

/// The refusal of a database that change data capture is not enabled on.
fn cdc_not_enabled(ci: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "sqlserver cdc: change data capture is not enabled on this database, so there is no \
             capture instance '{ci}' to read. As a sysadmin: `EXEC sys.sp_cdc_enable_db`, enable \
             CDC on each captured table (`sys.sp_cdc_enable_table`), then re-run. Disabling CDC \
             on a database removes every capture instance with the changes it held: if it was \
             enabled before, the next run says how to re-baseline the stream."
        ),
    )
}

/// Why `table` of the cdc schema did not answer for capture instance `ci`: it is not there, or the server refused the read.
pub(super) fn catalog_unread(table: &str, ci: &str, e: tiberius::error::Error) -> anyhow::Error {
    refused_read(ReadRefusal::of(e.code()), table, ci, e)
}

/// The refusal of a read of `table` the server turned down as `refusal` says.
fn refused_read(
    refusal: ReadRefusal,
    table: &str,
    ci: &str,
    e: tiberius::error::Error,
) -> anyhow::Error {
    let unread = |e| {
        crate::error::coded_driver(
            crate::error::codes::SOURCE_QUERY_FAILED,
            &MSSQL,
            &format!(
                "sqlserver cdc: reading {table} for capture instance '{ci}' (the login needs \
                 SELECT on the cdc schema)"
            ),
            e,
        )
    };
    match refusal {
        ReadRefusal::NoObject => seeded!(
            "cdc-off-told-as-a-missing-grant",
            unread(e),
            cdc_not_enabled(ci)
        ),
        ReadRefusal::Denied | ReadRefusal::Other => unread(e),
    }
}

/// The refusal of a `table:` that names another relation than its capture instance emits.
fn capture_instance_mismatch(
    export: &str,
    t: &str,
    ci: &str,
    schema: &str,
    table: &str,
) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH,
        format!(
            "sqlserver cdc: export '{export}' configures `table: {t}` while capture \
             instance '{ci}' emits changes for `{schema}.{table}` — the two \
             name different relations, so the snapshot would back up one and \
             the drain capture the other. Set `table:` to `{schema}.{table}`, \
             or point `capture_instance:` at the table you meant."
        ),
    )
}

/// The table `capture_instance` captures on the server of `url`, asked outside a run.
pub fn source_object_of_capture_instance(
    url: &str,
    capture_instance: &str,
    tls: Option<&TlsConfig>,
) -> Result<Option<(String, String)>> {
    source_object_of(SourceLink::alone(url, tls), capture_instance)
}

/// The table `capture_instance` captures; `None` when the database has no such instance.
pub(crate) fn source_object_of(
    source: SourceLink<'_>,
    capture_instance: &str,
) -> Result<Option<(String, String)>> {
    let mut asked = MssqlSource::lent(source)?;
    let (rt, client) = asked.session()?;

    let rows = rt
        .block_on(async {
            client
                .query(
                    "SELECT OBJECT_SCHEMA_NAME(source_object_id), \
                            OBJECT_NAME(source_object_id) \
                     FROM cdc.change_tables WHERE capture_instance = @P1",
                    &[&capture_instance],
                )
                .await
        })
        .map_err(|e| catalog_unread("cdc.change_tables", capture_instance, e))?;
    let row = rt.block_on(async { rows.into_row().await }).map_err(|e| {
        crate::error::coded_driver(
            crate::error::codes::SOURCE_QUERY_FAILED,
            &MSSQL,
            &format!(
                "sqlserver cdc: reading the cdc.change_tables row for capture \
                 instance '{capture_instance}'"
            ),
            e,
        )
    })?;
    let named: Option<(Option<String>, Option<String>)> = row.map(|row| {
        let s: Option<&str> = row.get(0);
        let t: Option<&str> = row.get(1);
        (s.map(str::to_string), t.map(str::to_string))
    });
    asked.leave(source);
    classify_source_object(capture_instance, named)
}

/// What a `cdc.change_tables` lookup MEANS — the decision, pulled out of the I/O.
fn classify_source_object(
    capture_instance: &str,
    named: Option<(Option<String>, Option<String>)>,
) -> Result<Option<(String, String)>> {
    match named {
        None => Ok(None),
        Some((Some(s), Some(t))) => Ok(Some((s, t))),
        Some(_) => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "sqlserver cdc: cdc.change_tables has a row for capture instance \
             '{capture_instance}', but its source object's schema and name read back \
             as NULL, so rivet cannot tell which relation it captures. Two causes, \
             in order of likelihood: (1) this login lacks permission on the source \
             TABLE — SQL Server hides object names from a principal that cannot see \
             the object, and a reader granted only `SELECT ON SCHEMA::cdc` hits this \
             on a perfectly healthy instance; grant it SELECT on the captured table. \
             (2) the table was dropped without disabling capture first, leaving the \
             row briefly orphaned — SQL Server Agent's capture job clears that within \
             seconds, so re-run shortly. Do NOT run `sp_cdc_disable_table` here: under \
             cause (1) it succeeds and destroys a working capture instance along with \
             every change it holds, and under cause (2) it fails with Msg 22931."
        ),
    }
}

/// The relation capture instance `ci` emits, from the lookup of its source `object`.
pub(super) fn emitted_relation(
    ci: &str,
    object: Result<Option<(String, String)>>,
) -> std::result::Result<String, UnresolvedCapture> {
    match object {
        Ok(Some((schema, table))) => Ok(format!("{schema}.{table}")),
        Ok(None) => Err(UnresolvedCapture {
            why: format!(
                "capture instance '{ci}' is not in cdc.change_tables (CDC not enabled yet, \
                 disabled since, or a typo)"
            ),
            remedy: "Enable capture on the table (`sys.sp_cdc_enable_table`) or correct \
                     `capture_instance:`",
        }),
        Err(e) => Err(UnresolvedCapture {
            remedy: match crate::error::named_code(&e) {
                Some(code) if code.id == codes::SOURCE_CDC_PREREQUISITE.id => {
                    "Enable change data capture as it says"
                }
                _ => "Restore this login's SELECT on the cdc schema",
            },
            why: format!("could not read cdc.change_tables for '{ci}': {e:#}"),
        }),
    }
}

/// What a stream records in every checkpoint beside its position.
#[derive(Default)]
struct Recorded {
    /// The database's identity at open.
    identity: Option<DbIdentity>,
    keys: StreamKeys,
}

pub(crate) struct MssqlChangeStream {
    session: MssqlSource,
    relation: Relation,
    window: Window,
    record: Recorded,
    /// Where an oversized poll batch's tail goes.
    spill_dir: Option<std::path::PathBuf>,
    /// The changes of the last poll not handed out yet.
    held: Committed,
    types: TypeWatch,
    /// The login may not read `cdc.ddl_history`; the operator was told once.
    switches_unread: bool,
    /// The grants the run resolved before its anchor.
    readable: Option<
        std::sync::Arc<std::collections::HashMap<String, crate::source::cdc::ReadableColumns>>,
    >,
    /// The columns `columns:` declares text, read as a batch export reads them.
    declared_text: crate::source::cdc::DeclaredText,
}

impl MssqlSource {
    /// The runtime and the open connection, its loss told as the driver tells one.
    fn wire(&mut self) -> tiberius::Result<(&tokio::runtime::Runtime, &mut MssqlClient)> {
        self.session().map_err(|e| tiberius::error::Error::Io {
            kind: std::io::ErrorKind::NotConnected,
            message: format!("{e:#}"),
        })
    }

    /// The rows of `sql`.
    fn rows(&mut self, sql: &str) -> std::result::Result<Vec<Row>, tiberius::error::Error> {
        let (rt, client) = self.wire()?;
        first_rows(rt, client, sql)
    }

    /// Hand `each` the rows of `sql` as they arrive, after a `None` that begins the answer; the answer begins anew when the server ended it as a deadlock victim.
    fn stream(&mut self, sql: &str, each: impl FnMut(Option<Row>)) -> tiberius::Result<()> {
        let (rt, client) = self.wire()?;
        each_row(rt, client, sql, each)
    }

    /// The rows of every answer of the batch `sql`.
    fn sets(&mut self, sql: &str) -> std::result::Result<Vec<Vec<Row>>, tiberius::error::Error> {
        let (rt, client) = self.wire()?;
        all_rows(rt, client, sql)
    }

    /// The first column of the rows of `sql` as text; none when the login may not read what it names, an error when the server did not answer.
    fn first_column(&mut self, sql: &str) -> Result<Vec<String>> {
        let rows = unless_denied(self.rows(sql), tiberius::error::Error::code)?.unwrap_or_default();
        Ok(rows
            .iter()
            .filter_map(|r| r.get::<&str, _>(0).map(str::to_string))
            .collect())
    }
}

/// The captured columns of `capture_instance` and the key of its table.
fn layout_on(source: &mut MssqlSource, capture_instance: &str) -> Result<Layout> {
    let told = unless_denied(
        source.sets(&layout_sql(capture_instance)),
        tiberius::error::Error::code,
    )?;
    Ok(told.map_or_else(Layout::default, |sets| Layout::of(&sets)))
}

/// Admit to `keys` the types `relation` holds now of the followed ones that are `unread`; a login that may not read it is told that only its changes are judged.
fn admit_held_types(
    source: &mut MssqlSource,
    relation: &Relation,
    keys: &mut StreamKeys,
    unread: &[String],
) -> Result<()> {
    let mut held = KeyTypesSeen::default();
    if !unread.is_empty() {
        let sql = held_types_sql((&relation.schema, &relation.table), keys, unread);
        match unless_denied(source.sets(&sql), tiberius::error::Error::code)? {
            Some(sets) => sets.iter().flatten().for_each(|row| held.take(row)),
            None => log::warn!(target: "rivet::source::mssql::cdc",
                "mssql cdc: this login may not read `{}.{}`, so rivet cannot see which types \
                 its `sql_variant` key holds already; those of its changes are still checked",
                relation.schema, relation.table
            ),
        }
    }
    keys.admit(&held, &relation.table)
}

/// Record in the `checkpoint` file that the rows of the table `keyed` by a load, whose baseline is taken next, carry the type of each `sql_variant` key.
pub(crate) fn record_variant_keys(
    source: SourceLink<'_>,
    keyed: &KeyedTable,
    checkpoint: &std::path::Path,
) -> Result<()> {
    let Some(position) = Position::load(checkpoint)? else {
        return Ok(());
    };
    let stamped = variant_keys_now(source, keyed)?.stamped(&position);
    match stamped.json() == position.json() {
        true => Ok(()),
        false => stamped.save(checkpoint),
    }
}

/// Record in the `checkpoint` file the types each `sql_variant` column of the primary key of `table` holds now, for a stream no load keys yet, whose baseline is taken next: a load keyed later is told them by the files.
pub(crate) fn record_held_types(
    source: SourceLink<'_>,
    (capture_instance, table): (&str, &[String]),
    checkpoint: &std::path::Path,
) -> Result<()> {
    let Some(position) = Position::load(checkpoint)? else {
        return Ok(());
    };
    let mut session = MssqlSource::lent(source)?;
    let layout = layout_on(&mut session, capture_instance)?;
    let mut keys = StreamKeys::new(VariantKeys::default(), None, Layout::default());
    let unread = keys.follow(&layout);
    if !unread.is_empty() {
        let relation = captured_relation(&mut session, capture_instance, table)?;
        admit_held_types(&mut session, &relation, &mut keys, &unread)?;
        keys.recorded.stamped(&position).save(checkpoint)?;
    }
    session.leave(source);
    Ok(())
}

/// What a stream that starts over now records of the `sql_variant` keys of the table `keyed` by a load.
pub(crate) fn variant_keys_now(source: SourceLink<'_>, keyed: &KeyedTable) -> Result<VariantKeys> {
    let Some(ci) = keyed.capture_instance.as_deref() else {
        return Ok(VariantKeys::default());
    };
    let mut session = MssqlSource::lent(source)?;
    let layout = layout_on(&mut session, ci)?;
    session.leave(source);
    Ok(VariantKeys::anew(&layout, keyed))
}

/// Refuse the table `keyed` by a load when it holds a second type of a `sql_variant` key and the rows of the stream that recorded `recorded` carry none.
pub(crate) fn refuse_untold_keys(
    source: SourceLink<'_>,
    keyed: &KeyedTable,
    recorded: VariantKeys,
) -> Result<()> {
    let Some(ci) = keyed.capture_instance.as_deref() else {
        return Ok(());
    };
    let mut session = MssqlSource::lent(source)?;
    let layout = layout_on(&mut session, ci)?;
    let all = layout.variant_keys(Some(keyed));
    if !all.is_empty() {
        let relation = captured_relation(&mut session, ci, std::slice::from_ref(&keyed.name))?;
        let mut keys = StreamKeys::new(recorded, Some(keyed.clone()), Layout::default());
        keys.follow(&layout);
        admit_held_types(&mut session, &relation, &mut keys, &all)?;
    }
    session.leave(source);
    Ok(())
}

/// The capture instance a stream polls and the table it captures.
struct Relation {
    capture_instance: String,
    schema: String,
    table: String,
}

impl Relation {
    /// Whether the config's `configured` table is the captured one.
    fn is(&self, configured: &str) -> bool {
        crate::source::cdc::sink::table_matches(
            crate::config::SourceType::Mssql,
            configured,
            &self.schema,
            &self.table,
        )
    }

    /// What reads the captured table whole.
    fn select_all(&self) -> crate::sql::Statement {
        let name = format!("{}.{}", self.schema, self.table);
        crate::sql::TableName::written(&name).select_all()
    }

    /// Refuse a capture instance that emits changes for none of the configured `tables`.
    fn refuse_unless_one_of(&self, tables: &[String]) -> Result<()> {
        if !tables.is_empty() && !tables.iter().any(|c| self.is(c)) {
            let Relation {
                capture_instance,
                schema,
                table,
            } = self;
            crate::rivet_bail!(
                crate::error::codes::CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH,
                "sqlserver cdc: capture instance '{}' emits changes for `{}.{}` (from \
                     cdc.change_tables), but no configured table matches it — the config asks for \
                     {:?}. Routing is byte-exact while SQL Server's collation is not, so every \
                     event would be dropped AND the checkpoint would advance past it, losing the \
                     changes for good. Set `table:` to `{}.{}` exactly as the catalog spells it.",
                capture_instance,
                schema,
                table,
                tables,
                schema,
                table
            );
        }
        Ok(())
    }
}

/// The part of the change table still to read.
struct Window {
    /// Internal read cursor — advanced per bounded batch so the next poll reads the following window.
    from_lsn: Option<String>,
    /// Open-time max-LSN ceiling (bare hex) for a bounded run.
    bound: Option<String>,
    /// The log end (bare hex) the last poll of an unbounded run read up to.
    head: Option<String>,
    /// Max changes to pull per poll — bounds drain memory to O(batch) instead of O(total change-table window).
    batch_limit: i64,
    /// A poll that returns no rows has drained the window up to the current max LSN.
    exhausted: bool,
}

impl Window {
    /// The statement that reads `columns` of the next batch of `capture_instance`.
    fn poll_sql(&self, capture_instance: &str, columns: &str) -> String {
        let from_expr = match &self.from_lsn {
            Some(hex) => after(hex),
            None => format!("sys.fn_cdc_get_min_lsn({})", literal(capture_instance)),
        };
        fill_sql(Poll {
            ci: capture_instance,
            columns,
            from_expr: &from_expr,
            batch: self.batch_limit,
            bound: self.bound.as_deref().or(self.head.as_deref()),
        })
    }

    /// Move past a batch that ended at `last`; a batch without rows drained the window.
    fn advance(&mut self, last: Option<String>) {
        match last {
            Some(lsn) => self.from_lsn = Some(lsn),
            None => self.exhausted = true,
        }
    }
}

/// What the stream knows of the captured columns' types.
#[derive(Default)]
struct TypeWatch {
    /// The types when the last poll was read.
    seen: Option<Types>,
    /// The login may not read `cdc.captured_columns`; the operator was told once.
    unread: bool,
}

impl TypeWatch {
    /// Keep the types read after a poll; whether the capture job is behind on one, and whether the rows of the poll can be trusted.
    fn compare(&mut self, now: Option<Types>) -> (bool, bool) {
        let behind = now.as_ref().is_some_and(|t| !t.behind.is_empty());
        let settled = !behind && now == self.seen;
        self.seen = now;
        (behind, settled)
    }
}

/// Whether the stream reads column `name` of wire type `ct` as the server's text: a type no Arrow type holds, or a rendered type `columns:` declares text.
fn reads_as_text(
    ct: tiberius::ColumnType,
    name: &str,
    declared_text: Option<&std::collections::BTreeSet<String>>,
) -> bool {
    let declared = declared_text.is_some_and(|c| c.contains(name))
        && utf8_is_rendered(ct)
        && seeded!("cdc-declared-text-reprinted", false, true);
    declared || renders_as_text(ct)
}

/// Connect for a stream from the position of `cfg`, refusing a malformed one and one of another database's log; with the connected database's identity.
fn connect_to_resume(
    source: SourceLink<'_>,
    cfg: &MssqlCdcConfig,
) -> Result<(MssqlSource, Option<DbIdentity>)> {
    if let Some(lsn) = &cfg.from_lsn
        && (lsn.is_empty() || lsn.len() % 2 != 0 || !lsn.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(crate::source::cdc::checkpoint_identity::checkpoint_invalid(
            format!("mssql cdc: malformed resume LSN {lsn:?}"),
        ));
    }
    let mut session = MssqlSource::lent(source)?;
    let (rt, client) = session.session()?;
    let identity = rt.block_on(db_identity(client))?;
    if cfg.from_lsn.is_some() {
        identity_verdict(cfg.checkpoint_identity.as_ref(), identity.as_ref()).enforce()?;
    }
    Ok((session, identity))
}

/// Refuse a checkpoint whose position the capture instance no longer holds, asked as the first poll asks it.
pub(crate) fn refuse_a_lost_position(
    source: SourceLink<'_>,
    capture_instance: &str,
    resume: Resume,
) -> Result<()> {
    let Some(lsn) = resume.from_lsn.clone() else {
        return Ok(());
    };
    let cfg = MssqlCdcConfig::of(capture_instance, resume);
    let (mut session, _) = connect_to_resume(source, &cfg)?;
    let ask = format!(
        "{} {}",
        poll_floor(capture_instance, &after(&lsn)),
        refuse_below_floor()
    );
    session.sets(&ask).map_err(poll_failure)?;
    session.leave(source);
    Ok(())
}

/// The error of a read the server failed for a reason of its own, with what change data capture needs set up.
fn read_failed(e: tiberius::error::Error) -> anyhow::Error {
    with_setup_hint(
        anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MSSQL, e),
        MSSQL_CDC_HINT,
    )
}

/// Refuse the first of `tables` that the server does not hold; only a name the login sees no object behind is read, because a refused read is an error line in the log.
fn refuse_an_absent_table(session: &mut MssqlSource, tables: &[String]) -> Result<()> {
    for table in tables {
        crate::source::cdc::validate_table_ident(table)?;
        let named = literal(table);
        let hidden = session.first_column(&format!(
            "SELECT N'hidden' WHERE OBJECT_ID({named}) IS NULL"
        ))?;
        if hidden.is_empty() {
            continue;
        }
        let Err(e) = session.sets(&format!("SELECT TOP 0 * FROM {table}")) else {
            continue;
        };
        match ReadRefusal::of(e.code()) {
            ReadRefusal::NoObject => {
                return Err(crate::source::cdc::table_absent(
                    "sqlserver",
                    table,
                    "a bare name is read in the login's default schema",
                ));
            }
            ReadRefusal::Denied => {}
            ReadRefusal::Other => return Err(read_failed(e)),
        }
    }
    Ok(())
}

/// The relation capture instance `ci` emits changes for, refused when the database has no such instance or it follows none of `tables`.
fn captured_relation(session: &mut MssqlSource, ci: &str, tables: &[String]) -> Result<Relation> {
    let (rt, client) = session.session()?;
    let row = rt.block_on(async {
        client
            .query(
                "SELECT OBJECT_SCHEMA_NAME(source_object_id), \
                            OBJECT_NAME(source_object_id) \
                     FROM cdc.change_tables WHERE capture_instance = @P1",
                &[&ci],
            )
            .await?
            .into_row()
            .await
    });
    let meta: Option<(String, String)> = match row {
        Ok(None) if seeded!("cdc-table-not-checked-at-open", true, false) => None,
        Ok(None) => {
            refuse_an_absent_table(session, tables)?;
            return Err(capture_instance_absent(ci, tables));
        }
        Ok(Some(row)) => row
            .get::<&str, _>(0)
            .zip(row.get::<&str, _>(1))
            .map(|(s, t)| (s.to_string(), t.to_string())),
        Err(e) => match ReadRefusal::of(e.code()) {
            ReadRefusal::NoObject => {
                refuse_an_absent_table(session, tables)?;
                return Err(cdc_not_enabled(ci));
            }
            ReadRefusal::Denied => None,
            ReadRefusal::Other => return Err(read_failed(e)),
        },
    };
    let (schema, table) = meta.unwrap_or_else(|| {
        ci.split_once('_')
            .map(|(s, t)| (s.to_string(), t.to_string()))
            .unwrap_or_else(|| (String::new(), ci.to_string()))
    });
    let relation = Relation {
        capture_instance: ci.to_string(),
        schema,
        table,
    };
    seeded!(
        "cdc-table-not-checked-at-open",
        Ok(()),
        relation.refuse_unless_one_of(tables)
    )?;
    Ok(relation)
}

/// The log end now (bare hex): what a bounded run, or one poll of an unbounded one, reads up to.
fn log_end(session: &mut MssqlSource) -> Result<Option<String>> {
    let (rt, client) = session.session()?;
    let max: Option<String> = rt.block_on(async {
        Ok::<_, anyhow::Error>(
            client
                .query(
                    "SELECT CONVERT(varchar(24), sys.fn_cdc_get_max_lsn(), 1)",
                    &[],
                )
                .await
                .ms()?
                .into_row()
                .await
                .ms()?
                .and_then(|r| r.get::<&str, _>(0).map(|s| s.to_string())),
        )
    })?;
    bound_of(max)
}

/// The position after one more change row at `lsn`, which is empty when the row carries none.
fn last_position(before: Option<String>, lsn: String) -> Option<String> {
    if lsn.is_empty() { before } else { Some(lsn) }
}

/// The server's max LSN `max` as bare lower-case hex, refused when it is not whole bytes of hex.
fn bound_of(max: Option<String>) -> Result<Option<String>> {
    let max = max.map(|s| s.trim_start_matches("0x").to_ascii_lowercase());
    if let Some(hex) = &max
        && (hex.is_empty() || hex.len() % 2 != 0 || !hex.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "mssql cdc: malformed max LSN {hex:?}"
        );
    }
    Ok(max)
}

/// The names and types of the captured columns of one poll, shared by all its changes.
#[derive(Default)]
struct ImageColumns {
    names: std::sync::Arc<[String]>,
    types: std::sync::Arc<[String]>,
}

impl ImageColumns {
    /// Those of change-table row `r`, without the server's own `__$` columns.
    fn of(r: &Row) -> Self {
        let captured = || r.columns().iter().filter(|c| !c.name().starts_with("__$"));
        Self {
            names: captured().map(|c| c.name().to_string()).collect(),
            types: captured()
                .map(|c| format!("{:?}", c.column_type()))
                .collect(),
        }
    }
}

/// How the rows of a poll become changes.
struct Images<'a> {
    relation: &'a Relation,
    /// The columns `columns:` declares text.
    declared_text: Option<&'a std::collections::BTreeSet<String>>,
    /// Whether each change carries its columns' types: an unbounded run outlives the types it began with.
    typed: bool,
}

impl Images<'_> {
    /// The LSN of change-table row `r`, whose captured columns are `image`, and the change it holds; no change for an update's old image.
    fn change_of(&self, r: &Row, image: &ImageColumns) -> Result<(String, Option<ChangeEvent>)> {
        let Relation { schema, table, .. } = self.relation;
        let mut op_code = 0i32;
        let mut lsn = String::new();
        let mut values: Vec<RivetValue> = Vec::new();
        for (idx, (col, data)) in r.cells().enumerate() {
            match col.name() {
                "__$operation" => {
                    if let ColumnData::I32(Some(v)) = data {
                        op_code = *v;
                    }
                }
                "__$start_lsn" => {
                    if let ColumnData::Binary(Some(b)) = data {
                        lsn = hex_bytes(b);
                    }
                }
                n if n.starts_with("__$") => {}
                n => {
                    values.push(if reads_as_text(col.column_type(), n, self.declared_text) {
                        match cell_text(data) {
                            Some(t) => RivetValue::Bytes(t.into_bytes()),
                            None => cell_fallthrough(data)?,
                        }
                    } else {
                        cell_to_rivet(r, idx, data)?
                    });
                }
            }
        }
        let Some(op) = map_op(op_code) else {
            return Ok((lsn, None));
        };
        refuse_legacy_lob_delete(op, r, schema, table)?;
        let (before, after) = if op.values_live_in_before() {
            (Some(values), None)
        } else {
            (None, Some(values))
        };
        let change = ChangeEvent {
            op,
            schema: schema.clone(),
            table: table.clone(),
            before,
            after,
            position: Position::new(json!({ "lsn": lsn })),
            committed: false,
            image_types: self.typed.then(|| image.types.clone()),
            image_names: Some(image.names.clone()),
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
        };
        Ok((lsn, Some(change)))
    }
}

/// The changes of one poll, buffered as its rows arrive.
struct Polled {
    batch: TxBuffer,
    /// The columns of its rows; `None` while no row came.
    image: Option<ImageColumns>,
    /// The highest LSN of its rows.
    last: Option<String>,
    /// The types of the keys whose rows carry none.
    key_types: KeyTypesSeen,
    /// Why a row could not be taken; the rest of the answer is then read and dropped.
    refused: Option<anyhow::Error>,
}

impl Polled {
    /// A poll no row of which came yet, whose tail goes to `spill_dir`.
    fn new(spill_dir: Option<std::path::PathBuf>) -> Self {
        Self {
            batch: TxBuffer::new(&TX_TERMS, spill_dir),
            image: None,
            last: None,
            key_types: KeyTypesSeen::default(),
            refused: None,
        }
    }

    /// Buffer the change of `row`, or keep why it could not be.
    fn take(&mut self, row: Row, images: &Images<'_>) {
        if self.refused.is_none() {
            self.refused = self.buffer(&row, images).err();
        }
        seeded!(
            "mssql-cdc-converted-rows-held",
            {
                let _held = Box::leak(Box::new(row));
            },
            drop(row)
        );
    }

    /// Convert `row` and buffer its change.
    fn buffer(&mut self, row: &Row, images: &Images<'_>) -> Result<()> {
        let image = self.image.get_or_insert_with(|| ImageColumns::of(row));
        let (lsn, change) = images.change_of(row, image)?;
        if let Some(ev) = change {
            self.key_types.take(row);
            self.batch
                .push(ev, crate::source::cdc::spill::encode_event, &lsn)?;
        }
        self.last = last_position(self.last.take(), lsn);
        Ok(())
    }

    /// The buffered changes, the highest LSN of the poll and the types of its untold keys, or why a row of it was refused.
    fn accepted(self) -> Result<(TxBuffer, Option<String>, KeyTypesSeen)> {
        match self.refused {
            Some(why) => Err(why),
            None => Ok((self.batch, self.last, self.key_types)),
        }
    }
}

impl MssqlChangeStream {
    /// Connect and bind to a capture instance.
    pub(crate) fn open(
        source: SourceLink<'_>,
        cfg: &MssqlCdcConfig,
        peek: crate::source::cdc::PeekBound,
        mode: DrainMode,
        configured_tables: &[String],
    ) -> Result<Self> {
        let (mut session, identity) = connect_to_resume(source, cfg)?;
        let relation = captured_relation(&mut session, &cfg.capture_instance, configured_tables)?;
        refuse_an_unreadable_log(&mut session, &cfg.capture_instance)?;
        let bound = match mode.is_bounded() {
            true => log_end(&mut session)?,
            false => None,
        };
        Ok(Self {
            session,
            relation,
            window: Window {
                from_lsn: cfg.from_lsn.clone(),
                bound,
                head: None,
                batch_limit: i64::try_from(peek.rows_capped())
                    .or_code(&codes::INTERNAL_SOURCE_INVARIANT)?,
                exhausted: false,
            },
            record: Recorded {
                identity,
                keys: StreamKeys::default(),
            },
            spill_dir: None,
            held: Committed::default(),
            types: TypeWatch::default(),
            switches_unread: false,
            readable: None,
            declared_text: crate::source::cdc::DeclaredText::default(),
        })
    }

    /// The stream of `capture_instance` on `source` (the factory path).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_url(
        source: SourceLink<'_>,
        capture_instance: &str,
        resume: Resume,
        peek: crate::source::cdc::PeekBound,
        mode: DrainMode,
        configured_tables: &[String],
        spill_dir: Option<std::path::PathBuf>,
        readable: Option<
            std::sync::Arc<std::collections::HashMap<String, crate::source::cdc::ReadableColumns>>,
        >,
    ) -> Result<Self> {
        Self::open(
            source,
            &MssqlCdcConfig::of(capture_instance, resume),
            peek,
            mode,
            configured_tables,
        )
        .map(|mut s| {
            s.spill_dir = spill_dir;
            s.readable = readable;
            s
        })
    }

    /// This stream with the columns of `declared` read as the text a batch export delivers.
    pub(crate) fn reading_declared_text(
        mut self,
        declared: crate::source::cdc::DeclaredText,
    ) -> Self {
        self.declared_text = declared;
        self
    }

    /// This stream with the `sql_variant` keys of its table, one of the `keyed` ones of a load, told apart as the checkpoint `resumed` records; one that `starts` its checkpoint carries their types.
    pub(crate) fn telling_keys_apart(
        mut self,
        keyed: &[KeyedTable],
        resumed: Option<&Position>,
        starts: bool,
    ) -> Result<Self> {
        let keyed = keyed.iter().find(|t| self.relation.is(&t.name)).cloned();
        let mut recorded = VariantKeys::of(resumed);
        let mut layout = Layout::default();
        if recorded.is_typed() || (starts && keyed.is_some()) {
            layout = layout_on(&mut self.session, &self.relation.capture_instance)?;
        }
        if let Some(keyed) = keyed.as_ref().filter(|_| starts) {
            recorded = VariantKeys::anew(&layout, keyed);
        }
        self.record.keys = StreamKeys::new(recorded, keyed, layout);
        Ok(self)
    }

    /// Look for the keys of several types whose rows carry none, before the first poll, and refuse the types the table holds already; a table without a `sql_variant` column is asked nothing.
    fn look_for_untold_keys(&mut self) -> Result<()> {
        if !self.record.keys.to_look_for() {
            return Ok(());
        }
        let variants = self.types.seen.as_ref().is_none_or(|t| t.variants);
        let layout = match variants {
            true => layout_on(&mut self.session, &self.relation.capture_instance)?,
            false => Layout::default(),
        };
        let keys = &mut self.record.keys;
        let unread = keys.follow(&layout);
        admit_held_types(&mut self.session, &self.relation, keys, &unread)
    }

    /// Refuse a batch read while the readable columns of the captured table differ from the ones the run resolved.
    fn refuse_grants_moved(&mut self) -> Result<()> {
        if seeded!("column-grants-mssql-batch-grants-not-reread", true, false) {
            return Ok(());
        }
        let Some(resolved) = self.readable.clone() else {
            return Ok(());
        };
        let mut configured: Vec<String> = resolved.keys().cloned().collect();
        configured.sort();
        let (rt, client) = self.session.session()?;
        let now = crate::mssql::column_grants::readable_now(rt, client, &configured)?;
        match crate::source::column_grants::first_grants_change(&configured, &resolved, &now) {
            Some(why) => Err(crate::error::coded(
                crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
                format!(
                    "sqlserver cdc: {why}; nothing read since the last delivered change was \
                     delivered. Re-run: the next run reads the grants as they are now and \
                     resumes from the checkpoint, so nothing is lost"
                ),
            )),
            None => Ok(()),
        }
    }

    /// Refuse the stream when the DDL history holds an `ALTER TABLE ... SWITCH` past the cursor; asked after the rows of a poll were read, so a switch between them is seen.
    fn refuse_a_partition_switch(&mut self) -> Result<()> {
        if self.switches_unread {
            return Ok(());
        }
        let Relation {
            capture_instance,
            schema,
            table,
        } = &self.relation;
        let sql = history_sql(capture_instance, self.window.from_lsn.as_deref());
        let history = match self.session.rows(&sql) {
            Ok(history) => history,
            Err(e) if is_denied(e.code()) => {
                self.switches_unread = true;
                log::warn!(target: "rivet::source::mssql::cdc", "{}", unread_warning(schema, table));
                return Ok(());
            }
            Err(e) => {
                return Err(with_setup_hint(
                    anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MSSQL, e),
                    MSSQL_CDC_HINT,
                ));
            }
        };
        let history = history.iter().filter_map(|r| {
            Some(RecordedDdl {
                lsn: bare_lsn(r.get::<&str, _>(0)?),
                statement: r.get::<&str, _>(1)?.to_string(),
            })
        });
        match first_switch(history) {
            Some(switch) => Err(refusal(schema, table, &switch)),
            None => Ok(()),
        }
    }

    /// The changes of one poll, read again until the change table holds them under the columns' types now.
    fn read_settled(&mut self) -> Result<Polled> {
        if self.types.seen.is_none() {
            self.types.seen = self.captured_types()?;
        }
        self.look_for_untold_keys()?;
        for _ in 0..STEPS {
            let captured = self
                .types
                .seen
                .as_ref()
                .map_or_else(Captured::default, |t| t.captured.clone());
            let relation = &self.relation;
            let window = &self.window;
            let images = Images {
                relation,
                declared_text: self.declared_text.columns(&relation.table),
                typed: window.bound.is_none(),
            };
            let mut polled = Polled::new(None);
            read_computed(
                &mut self.session,
                relation,
                (&captured, &self.record.keys),
                |columns| window.poll_sql(&relation.capture_instance, columns),
                |row| match row {
                    None => polled = Polled::new(self.spill_dir.clone()),
                    Some(row) => polled.take(row, &images),
                },
            )?;
            if polled.image.is_none() {
                return Ok(polled);
            }
            let now = self.captured_types()?;
            let (behind, settled) = self.types.compare(now);
            if settled || seeded!("cdc-retyped-cell-lands-as-written", true, false) {
                return Ok(polled);
            }
            if behind {
                std::thread::sleep(STEP);
            }
        }
        let behind = self.types.seen.take().map_or(Vec::new(), |t| t.behind);
        Err(crate::mssql::capture_lag::refusal(
            &self.relation.schema,
            &self.relation.table,
            &behind,
        ))
    }

    /// The types of the captured columns now, `None` once the login may not read them: the server denies the change table's side and leaves the table's out.
    fn captured_types(&mut self) -> Result<Option<Types>> {
        if self.types.unread {
            return Ok(None);
        }
        let sql = types_sql(&self.relation.capture_instance);
        match unless_denied(self.session.sets(&sql), tiberius::error::Error::code)? {
            Some(sets) => {
                let types = seen_types(&sets, &self.relation)?;
                if !types.is_empty() {
                    return Ok(Some(types));
                }
            }
            None => refuse_unlisted_computed(&mut self.session, &self.relation)?,
        }
        self.types.unread = true;
        log::warn!(target: "rivet::source::mssql::cdc", "{}", crate::mssql::capture_lag::unread_warning(&self.relation.schema, &self.relation.table));
        Ok(None)
    }

    /// Poll ONE **bounded batch** of the change table into `held`.
    fn fill(&mut self) -> Result<()> {
        self.refuse_grants_moved()?;
        if self.window.bound.is_none() {
            self.window.head = log_end(&mut self.session)?;
        }
        let polled = self.read_settled()?;
        self.refuse_a_partition_switch()?;
        let (mut batch, max_lsn, key_types) = polled.accepted()?;
        self.record.keys.admit(&key_types, &self.relation.table)?;
        let (evs, spooled) = batch.close_groups(
            crate::source::cdc::spill::decode_event,
            &max_lsn.as_deref().unwrap_or(""),
        )?;
        let evs = seeded!(
            "committed-every-event",
            evs.into_iter()
                .map(|mut e| {
                    e.committed = true;
                    e
                })
                .collect::<Vec<_>>(),
            evs
        );
        self.held.hold(evs, spooled);
        self.window.advance(max_lsn);
        Ok(())
    }

    /// The number of columns the run may deliver of this stream's table; `None` without `columns_from: grants`.
    fn readable_count(&self) -> Option<usize> {
        self.readable
            .as_ref()?
            .iter()
            .find(|(configured, _)| self.relation.is(configured))
            .map(|(_, r)| r.columns.len())
    }
}

impl ChangeStream for MssqlChangeStream {
    fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        use crate::source::cdc::RowImage;
        if seeded!("cdc-stdout-partial-image", _tables.is_empty(), false) {
            return Ok(RowImage::Whole);
        }
        let readable = self.readable_count();
        let session = &mut self.session;
        row_image_with(
            &mut |sql| session.first_column(&sql),
            &self.relation.capture_instance,
            readable,
            true,
        )
    }

    fn engine(&self) -> crate::config::SourceType {
        crate::config::SourceType::Mssql
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
        Some(Box::new(self.session))
    }

    /// The columns the run may read, with the type of each key where the rows carry it; `None` for a table read whole.
    fn readable_columns(&self, configured: &str) -> Option<crate::source::cdc::ReadableColumns> {
        let granted = self.readable.as_ref().and_then(|r| r.get(configured));
        let keys = &self.record.keys;
        if !self.relation.is(configured) || !keys.recorded.is_typed() {
            return granted.cloned();
        }
        let whole = || crate::source::cdc::ReadableColumns {
            columns: keys.layout.columns.clone(),
            select: self.relation.select_all(),
            unreadable: Vec::new(),
        };
        let read = granted.cloned().unwrap_or_else(whole);
        let select = keys.recorded.typed_read(&read.select)?;
        Some(crate::source::cdc::ReadableColumns { select, ..read })
    }

    /// The capture instance names its source object in `cdc.change_tables`, so this engine ALWAYS knows the real pair.
    fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
        &crate::source::cdc::OpenedKeys::NOT_READ
    }

    fn resolved_identity(&self, configured: &str) -> Option<(String, String)> {
        let Relation { schema, table, .. } = &self.relation;
        self.relation
            .is(configured)
            .then(|| (schema.clone(), table.clone()))
    }

    fn checkpoint_of(
        &self,
        position: &crate::source::cdc::Position,
    ) -> crate::source::cdc::Position {
        let Recorded { identity, keys } = &self.record;
        keys.recorded
            .stamped(&with_identity(position, identity.as_ref()))
    }

    fn drained_frontier(&self) -> Option<crate::source::cdc::Position> {
        let Window {
            exhausted,
            bound,
            head,
            from_lsn,
            ..
        } = &self.window;
        let quiet = seeded!(
            "continuous-cdc-quiet-table-leaves-the-checkpoint-behind",
            None,
            head.as_deref()
        );
        drained_frontier(*exhausted, bound.as_deref().or(quiet), from_lsn.as_deref())
            .map(|lsn| Position::new(json!({ "lsn": lsn })))
    }

    fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
        None
    }
    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        loop {
            let next = self.held.next(crate::source::cdc::spill::decode_event);
            if seeded!(
                "pk-move-without-delete-mssql",
                next.as_ref()
                    .and_then(|n| n.as_ref().ok())
                    .is_some_and(|ev| {
                        ev.op == ChangeOp::Delete
                            && self.held.first().is_some_and(|n| {
                                n.op == ChangeOp::Insert
                                    && n.table == ev.table
                                    && n.position == ev.position
                            })
                    }),
                false
            ) {
                continue;
            }
            match next {
                Some(handed) => return Some(handed),
                None if self.window.exhausted => return None,
                None => {
                    if let Err(e) = self.fill() {
                        return Some(Err(e));
                    }
                }
            }
        }
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        vec![]
    }

    fn ack(&mut self, _position: &Position) -> Result<()> {
        Ok(())
    }
}

/// The open-time bound a drained bounded run may checkpoint at, when it is past a resumed cursor.
fn drained_frontier(exhausted: bool, bound: Option<&str>, from: Option<&str>) -> Option<String> {
    let (b, f) = (bound?.to_ascii_lowercase(), from?.to_ascii_lowercase());
    (exhausted && b.len() == f.len() && b > f).then_some(b)
}

/// The refusal of a delete whose row image holds no value for the legacy LOB columns `cols` (SQL Server `text`, `ntext`, `image`).
fn lob_delete_refusal(schema: &str, table: &str, cols: &[String]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "sqlserver cdc: {schema}.{table}: a delete carries no value for the legacy column(s) \
             {}: the change table holds NULL for `text`, `ntext` and `image` on a delete, so the \
             row cannot be delivered without fabricating those cells as NULL. {LEGACY_LOB_REMEDY}, and \
             re-baseline: this delete stays in the old capture instance. {}",
            cols.join(", "),
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    )
}

/// How a table leaves the legacy LOB types.
pub(super) const LEGACY_LOB_REMEDY: &str = "Convert the column(s) to `varchar(max)`, `nvarchar(max)` or \
     `varbinary(max)`, create a new capture instance over the table (`sp_cdc_enable_table` with a \
     new `@capture_instance`), point the export's `cdc.capture_instance` at it";

/// Refuse a delete row whose captured columns include `text`, `ntext` or `image`, which the change table holds as NULL on a delete.
fn refuse_legacy_lob_delete(op: ChangeOp, r: &Row, schema: &str, table: &str) -> Result<()> {
    if op != ChangeOp::Delete || seeded!("cdc-legacy-lob-delete-null", true, false) {
        return Ok(());
    }
    let cols: Vec<String> = r
        .columns()
        .iter()
        .filter(|c| !c.name().starts_with("__$") && has_no_delete_image(c.column_type()))
        .map(|c| c.name().to_string())
        .collect();
    if cols.is_empty() {
        return Ok(());
    }
    Err(lob_delete_refusal(schema, table, &cols))
}

/// `__$operation` → canonical op.
fn map_op(code: i32) -> Option<ChangeOp> {
    match code {
        1 => Some(ChangeOp::Delete),
        2 => Some(ChangeOp::Insert),
        4 => Some(ChangeOp::Update),
        _ => None,
    }
}

/// Map a captured source cell to a typed [`RivetValue`].
fn cell_from_data(data: &ColumnData<'_>) -> Option<RivetValue> {
    #[expect(clippy::wildcard_enum_match_arm)]
    Some(match data {
        ColumnData::Bit(Some(b)) => RivetValue::Bool(*b),
        ColumnData::U8(Some(v)) => RivetValue::Int(i64::from(*v)),
        ColumnData::I16(Some(v)) => RivetValue::Int(i64::from(*v)),
        ColumnData::I32(Some(v)) => RivetValue::Int(i64::from(*v)),
        ColumnData::I64(Some(v)) => RivetValue::Int(*v),
        ColumnData::F32(Some(v)) => RivetValue::Float(f64::from(*v)),
        ColumnData::F64(Some(v)) => RivetValue::Float(*v),
        ColumnData::String(Some(s)) => RivetValue::Bytes(s.as_bytes().to_vec()),
        ColumnData::Guid(Some(g)) => RivetValue::Bytes(g.as_bytes().to_vec()),
        ColumnData::Binary(Some(b)) => RivetValue::Bytes(b.to_vec()),
        ColumnData::Numeric(Some(n)) => seeded!(
            "mssql-money-decoded-as-f64",
            RivetValue::Float(
                n.value().to_string().parse::<f64>().unwrap_or(f64::NAN)
                    / 10f64.powi(i32::from(n.scale()))
            ),
            RivetValue::Bytes(numeric_to_decimal_string(n.value(), n.scale()).into_bytes())
        ),
        _ => return None,
    })
}

/// Microseconds since midnight, truncating sub-microsecond nanos.
/// Nanoseconds since midnight: a `time(7)` keeps its 100ns tick, and the column's builder decides the unit.
fn naive_time_to_nanos(t: NaiveTime) -> i64 {
    i64::from(t.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(t.nanosecond())
}

/// The typed value of cell `idx` of `row`, whose raw data is `data`.
pub(super) fn cell_to_rivet(row: &Row, idx: usize, data: &ColumnData<'_>) -> Result<RivetValue> {
    if let Some(v) = cell_from_data(data) {
        return Ok(v);
    }
    let unreadable = |e: tiberius::error::Error| {
        anyhow::Error::new(crate::error::CodedError::new(
            crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
            format!("mssql cdc: column {idx}: cannot read {data:?}: {e}"),
        ))
    };
    #[expect(clippy::wildcard_enum_match_arm)]
    Ok(match data {
        ColumnData::DateTimeOffset(_) => row
            .try_get::<chrono::DateTime<chrono::FixedOffset>, _>(idx)
            .map_err(unreadable)?
            .map_or(RivetValue::Null, |dt| RivetValue::DateTime(dt.naive_utc())),
        ColumnData::DateTime(_) => row
            .try_get::<NaiveDateTime, _>(idx)
            .map_err(unreadable)?
            .map_or(RivetValue::Null, |dt| {
                RivetValue::DateTime(arrow_convert::nearest_micro(dt))
            }),
        ColumnData::DateTime2(_) | ColumnData::SmallDateTime(_) => row
            .try_get::<NaiveDateTime, _>(idx)
            .map_err(unreadable)?
            .map_or(RivetValue::Null, RivetValue::DateTime),
        ColumnData::Date(_) => row
            .try_get::<NaiveDate, _>(idx)
            .map_err(unreadable)?
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .map_or(RivetValue::Null, RivetValue::DateTime),
        ColumnData::Time(_) => row
            .try_get::<NaiveTime, _>(idx)
            .map_err(unreadable)?
            .map_or(RivetValue::Null, |t| {
                seeded!(
                    "mssql-time7-lands-at-microseconds",
                    RivetValue::TimeMicros(naive_time_to_nanos(t) / 1_000),
                    RivetValue::TimeNanos(naive_time_to_nanos(t))
                )
            }),
        other => cell_fallthrough(other)?,
    })
}

/// NULL for a true SQL NULL; a refusal for a valued cell no arm above decodes, never a silent NULL.
fn cell_fallthrough(data: &ColumnData<'_>) -> Result<RivetValue> {
    if arrow_convert::is_null_cell(data) {
        return Ok(RivetValue::Null);
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
        "mssql cdc: no decoder for a captured {data:?} value — refusing rather than writing NULL"
    )
}

/// Refuse to anchor a baseline in a database the catalog has CDC off for.
fn refuse_cdc_off(enabled: bool) -> Result<()> {
    if enabled {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mssql cdc initial snapshot: CDC is not enabled on the database — enable it first \
         (EXEC sys.sp_cdc_enable_db) so the anchor exists before the snapshot"
    )
}

/// T-SQL: the position before every change instance `@P1` will hold when the capture job has not reached its start, otherwise the end of the scanned log; and how many `sql_variant` columns the instance captures.
const ANCHOR_SQL: &str = "DECLARE @max binary(10) = sys.fn_cdc_get_max_lsn(); \
    SELECT CONVERT(varchar(24), ISNULL((SELECT sys.fn_cdc_decrement_lsn(start_lsn) \
        FROM cdc.change_tables WHERE capture_instance = @P1 AND (@max IS NULL OR start_lsn > @max)), \
        @max), 1), \
        (SELECT COUNT(*) FROM sys.columns WHERE system_type_id = 98 AND object_id = \
            (SELECT object_id FROM cdc.change_tables WHERE capture_instance = @P1))";

/// Persist the anchor for `cdc.initial: snapshot` to `ckpt`, BEFORE the snapshot read; whether the instance captures a `sql_variant` column.
pub(crate) fn pin_checkpoint_at_max_lsn(
    source: SourceLink<'_>,
    capture_instance: &str,
    ckpt: &std::path::Path,
) -> Result<bool> {
    let mut src = MssqlSource::lent(source)?;
    let probe = src.cdc_health(None)?;
    refuse_cdc_off(probe.cdc_enabled)?;
    let (rt, client) = src.session()?;
    let (identity, anchor) = rt.block_on(async {
        let identity = db_identity(client).await?;
        let anchor = client
            .query(ANCHOR_SQL, &[&capture_instance])
            .await
            .ms()?
            .into_row()
            .await
            .ms()?
            .and_then(|r| Some((bare_lsn(r.get::<&str, _>(0)?), r.get::<i32, _>(1))));
        Ok::<_, anyhow::Error>((identity, anchor))
    })?;
    src.leave(source);
    let (anchor, variants) = anchor.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            format!(
                "mssql cdc initial snapshot: the capture job has not scanned the log yet and \
                 capture instance '{capture_instance}' has no start position — start the job \
                 (EXEC sys.sp_cdc_start_job @job_type = N'capture') and run again"
            ),
        )
    })?;
    with_identity(
        &Position::new(serde_json::json!({ "lsn": anchor })),
        identity.as_ref(),
    )
    .save(ckpt)?;
    Ok(variants.is_some_and(|variants| variants > 0))
}

/// A server-rendered LSN (`0x…`) as the bare lowercase hex a checkpoint stores.
fn bare_lsn(s: &str) -> String {
    s.trim_start_matches("0x")
        .trim_start_matches("0X")
        .to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use crate::mssql::cdc;

    /// A declared column is read as text only where the batch reader renders its type, an undeclared one only where no Arrow type holds it.
    #[test]
    fn a_cell_is_read_as_text_where_the_batch_export_reads_it_so() {
        use tiberius::ColumnType as T;
        let declared = std::collections::BTreeSet::from(["at".to_string()]);
        for (ct, name, want) in [
            (T::Datetime2, "at", true),
            (T::Datetime2, "other", false),
            (T::Daten, "at", false),
            (T::Xml, "other", true),
        ] {
            let read = cdc::reads_as_text(ct, name, Some(&declared));
            assert_eq!(read, want, "{ct:?} {name}");
        }
        assert!(!cdc::reads_as_text(T::Datetime2, "at", None));
    }

    #[test]
    fn an_absent_capture_instance_is_refused_by_code_with_what_to_do() {
        let err = cdc::capture_instance_absent("dbo_orders", &["dbo.orders".to_string()]);
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert_eq!(
            err.to_string(),
            "sqlserver cdc: capture instance 'dbo_orders' of table `dbo.orders` is not in \
             `cdc.change_tables`, so no change can be read. Enable CDC on the table \
             (`sys.sp_cdc_enable_table`), or fix `capture_instance:` in the export, then re-run. \
             Dropping a table, or disabling CDC on it, removes its capture instance with every \
             change it held: if the table was dropped, take it out of the config: the rows it had \
             stay in the destination until you delete them there; if it is still there, enable CDC \
             again, and the next run says how to re-baseline the stream."
        );
        let bare = cdc::capture_instance_absent("dbo_orders", &[]).to_string();
        assert!(
            bare.starts_with("sqlserver cdc: capture instance 'dbo_orders' is not in"),
            "{bare}"
        );
    }

    /// Only Msg 208, a missing object, reads as a database without CDC: a denied read and a lost connection do not.
    #[test]
    fn a_database_without_cdc_is_refused_by_code_with_what_to_do() {
        use crate::mssql::cdc::ReadRefusal::{self, Denied, NoObject, Other};
        let of = [Some(208), Some(229), Some(18456), None].map(ReadRefusal::of);
        assert_eq!(of, [NoObject, Denied, Other, Other]);
        let err = crate::mssql::cdc::cdc_not_enabled("dbo_orders");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        let shown = err.to_string();
        for part in [
            "capture instance 'dbo_orders'",
            "sys.sp_cdc_enable_db",
            "sys.sp_cdc_enable_table",
        ] {
            assert!(shown.contains(part), "{part}: {shown}");
        }
    }

    #[test]
    fn a_table_contradicting_its_capture_instance_is_refused_by_code() {
        let err =
            cdc::capture_instance_mismatch("orders", "dbo.orders", "dbo_sales", "dbo", "sales");
        crate::error::assert_coded(&err, "RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH", 1);
        assert!(
            format!("{err}").contains("Set `table:` to `dbo.sales`"),
            "{err}"
        );
    }

    #[test]
    fn only_a_drained_resumed_cursor_below_the_bound_yields_a_frontier() {
        use crate::mssql::cdc::drained_frontier as f;
        assert_eq!(f(true, Some("00FF"), Some("0010")), Some("00ff".into()));
        assert_eq!(f(false, Some("00ff"), Some("0010")), None, "not drained");
        assert_eq!(f(true, None, Some("0010")), None, "no end of the log known");
        assert_eq!(f(true, Some("00ff"), None), None, "no cursor");
        assert_eq!(f(true, Some("00ff"), Some("00ff")), None, "already there");
        assert_eq!(f(true, Some("0010"), Some("00ff")), None, "never backwards");
        assert_eq!(f(true, Some("0fff"), Some("ff")), None, "unequal widths");
    }

    /// Only a database with CDC off refuses the anchor, by the prerequisite code.
    #[test]
    fn a_baseline_is_anchored_only_where_cdc_is_enabled() {
        cdc::refuse_cdc_off(true).expect("CDC is enabled");
        let refused = cdc::refuse_cdc_off(false).expect_err("CDC is off");
        let code = crate::error::error_code(&refused);
        assert_eq!(code, Some(crate::error::codes::SOURCE_CDC_PREREQUISITE.id));
    }

    #[test]
    fn the_pinned_anchor_uses_the_event_lsn_case_so_warehouse_views_rank_it_right() {
        let anchor = cdc::bare_lsn("0x0000002D000000D80194");
        assert_eq!(
            anchor,
            crate::types::hex_bytes(&[0, 0, 0, 0x2d, 0, 0, 0, 0xd8, 0x01, 0x94])
        );
        let older_event = crate::types::hex_bytes(&[0, 0, 0, 0x2a, 0, 0, 0x01, 0xa8, 0, 0x04]);
        assert!(
            anchor > older_event,
            "BigQuery/Snowflake order __pos.lsn as a string: {anchor} vs {older_event}"
        );
    }

    /// The words of the tx-buffer refusal, the spill lines and the spill file, which live tests and the soak parse.
    #[test]
    fn the_tx_buffer_is_named_in_the_engines_own_words() {
        let t = cdc::TX_TERMS;
        assert_eq!(
            [t.tag, t.subject, t.unit, t.label, t.repeats],
            [
                "mssql",
                "one poll batch (one or more transactions)",
                "poll batch",
                "mssql-batch",
                "",
            ]
        );
    }

    /// A capture instance the catalog names gives its relation; one it does not name and a catalog that cannot be read each give their own remedy.
    #[test]
    fn an_unresolved_capture_instance_names_its_reason_and_its_remedy() {
        let object = Some(("dbo".to_string(), "orders".to_string()));
        assert_eq!(
            cdc::emitted_relation("ci", Ok(object)).unwrap(),
            "dbo.orders"
        );
        let absent = cdc::emitted_relation("ci", Ok(None)).unwrap_err();
        assert_eq!(
            (absent.why.as_str(), absent.remedy),
            (
                "capture instance 'ci' is not in cdc.change_tables (CDC not enabled yet, \
                 disabled since, or a typo)",
                "Enable capture on the table (`sys.sp_cdc_enable_table`) or correct \
                 `capture_instance:`"
            )
        );
        let unread = cdc::emitted_relation("ci", Err(test_anyhow!("denied"))).unwrap_err();
        assert_eq!(
            (unread.why.as_str(), unread.remedy),
            (
                "could not read cdc.change_tables for 'ci': denied",
                "Restore this login's SELECT on the cdc schema"
            )
        );
        for (code, remedy) in [
            (
                crate::error::codes::SOURCE_CDC_PREREQUISITE,
                "Enable change data capture as it says",
            ),
            (
                crate::error::codes::SOURCE_QUERY_FAILED,
                "Restore this login's SELECT on the cdc schema",
            ),
        ] {
            let unread = cdc::emitted_relation("ci", Err(crate::error::coded(code, "why")));
            assert_eq!(unread.unwrap_err().remedy, remedy, "{}", code.id);
        }
    }

    /// Only an absent cdc object means that change data capture is off; every other refusal is a failed read.
    #[test]
    fn a_cdc_catalog_that_is_absent_is_told_apart_from_one_that_is_not_readable() {
        use crate::mssql::cdc::ReadRefusal;
        for (refusal, code) in [
            (ReadRefusal::NoObject, "RIVET_SOURCE_CDC_PREREQUISITE"),
            (ReadRefusal::Denied, "RIVET_SOURCE_QUERY_FAILED"),
            (ReadRefusal::Other, "RIVET_SOURCE_QUERY_FAILED"),
        ] {
            let e = tiberius::error::Error::Protocol("refused".into());
            let err = cdc::refused_read(refusal, "cdc.change_tables", "dbo_orders", e);
            crate::error::assert_coded(&err, code, 1);
            assert!(err.to_string().contains("'dbo_orders'"), "{err}");
        }
    }

    /// The three outcomes of a `cdc.change_tables` lookup, kept apart.
    #[test]
    fn a_lookup_tells_a_missing_instance_from_unreadable_object_names() {
        assert_eq!(
            cdc::classify_source_object("dbo_orders", None).expect("no row is not an error"),
            None,
            "no row means the catalog does not know this instance — the caller then \
             says so and points at sp_cdc_enable_table, which is the right repair \
             for THAT state"
        );
        assert_eq!(
            cdc::classify_source_object(
                "dbo_orders",
                Some((Some("dbo".into()), Some("orders".into()))),
            )
            .expect("a complete row resolves"),
            Some(("dbo".to_string(), "orders".to_string()))
        );
        let err = cdc::classify_source_object("dbo_orders", Some((None, None)))
            .expect_err("a row whose source object is gone is neither a resolution nor an absence")
            .to_string();
        assert!(
            err.to_lowercase().contains("permission"),
            "NULL object names are produced by METADATA VISIBILITY far more often \
             than by a dropped table — rivet's own documented least-privilege reader \
             (`GRANT SELECT ON SCHEMA::cdc`) reads NULL/NULL on a healthy instance \
             (MEASURED against `sa` on the same row). A message that names only the \
             rare cause sends the operator to repair something that is not broken: \
             {err}"
        );
        let permission_at = err.find("permission").expect("the likely cause is named");
        let dropped_at = err.find("dropped").expect("the rare cause is named");
        assert!(
            permission_at < dropped_at,
            "the causes must be ordered by LIKELIHOOD — metadata visibility is what a \
             least-privilege reader hits every run, a dropped table is a few-second \
             window. Leading with the rare one sends the operator to repair something \
             that is not broken: {err}"
        );
        assert!(
            err.contains("grant it SELECT on the captured table"),
            "and the repair for that likely cause must be IN the message — measured, \
             granting SELECT on the base table makes OBJECT_SCHEMA_NAME return the \
             name and rivet proceed. Without it the operator is told what is wrong and \
             not what to do: {err}"
        );
        assert!(
            err.contains("Do NOT run `sp_cdc_disable_table`"),
            "the message must carry the explicit warning, not merely avoid one \
             phrasing of the advice. MEASURED both branches: under the permission \
             cause that command SUCCEEDS and destroys a working capture instance with \
             every change it still holds; under the orphan cause it FAILS with Msg \
             22931. Destructive on one branch, impossible on the other — an operator \
             has to be told so in the message itself: {err}"
        );
        assert!(
            !err.contains("does not know"),
            "and it must not claim the instance is unknown when the row is right \
             there — that is a different state with a different repair: {err}"
        );
    }

    fn ckpt(j: serde_json::Value) -> crate::source::cdc::Position {
        crate::source::cdc::Position::new(j)
    }

    /// The whole point: absence of `lsn` is an ERROR, absence of `pinned` is a documented default.
    #[test]
    fn a_checkpoint_without_an_lsn_is_refused_not_read_as_absent() {
        let fresh = resume_from_checkpoint(None, "/x").expect("no checkpoint is not an error");
        assert_eq!(fresh.from_lsn, None);

        let r = resume_from_checkpoint(Some(&ckpt(serde_json::json!({"lsn": "0a0b"}))), "/x")
            .expect("an lsn without `pinned` is a legacy checkpoint, still valid");
        assert_eq!(r.from_lsn.as_deref(), Some("0a0b"));
        let legacy = resume_from_checkpoint(
            Some(&ckpt(serde_json::json!({"lsn": "0a0b", "pinned": true}))),
            "/x",
        )
        .unwrap();
        assert_eq!(
            legacy.from_lsn.as_deref(),
            Some("0a0b"),
            "an anchor written by rivet 0.31 or older is an ordinary position: below the instance's start it is refused like any other"
        );

        for missing in [
            serde_json::json!({}),
            serde_json::json!({"pinned": false}),
            serde_json::json!({"lsn_renamed_by_a_future_version": "0a0b"}),
            serde_json::json!({"lsn": 2571}),
            serde_json::json!({"lsn": null}),
        ] {
            let err = resume_from_checkpoint(Some(&ckpt(missing.clone())), "/tmp/c.ckpt")
                .expect_err(&format!(
                    "{missing} carries no readable position — treating it as absent re-reads \
                     the ENTIRE retained change table under a green exit (measured: ids \
                     [1,2,3,4] delivered where [4] was owed)"
                ));
            assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID")
            );
            let err = err.to_string();
            assert!(
                err.contains("lsn") && err.contains("/tmp/c.ckpt"),
                "the refusal must name the key AND the file, or an operator cannot act on \
                 it: {err}"
            );
            assert!(
                err.ends_with(&format!(
                    "Restore the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                )),
                "the remedy must be anchor FIRST, then re-snapshot: {err}"
            );
        }
    }

    use crate::mssql::arrow_convert::numeric_to_decimal_string;
    use crate::mssql::cdc::{
        MssqlCdcConfig, MssqlChangeStream, Poll, Resume, after, cell_fallthrough, cell_from_data,
        connect_to_resume, fill_sql, is_retention_gap, map_op, naive_time_to_nanos,
        refuse_legacy_lob_delete, refuse_partial_with, resume_from_checkpoint, row_image_sql,
        row_image_verdict,
    };
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeOp, ChangeStream, DrainMode};
    use crate::source::engine_interface::SourceLink;
    use chrono::NaiveTime;
    use tiberius::{ColumnData, Row};

    #[test]
    fn a_valued_cell_without_a_decoder_is_refused_not_nulled() {
        let valued = ColumnData::I32(Some(7));
        let err = cell_fallthrough(&valued).expect_err("a valued cell must not become NULL");
        assert_eq!(crate::error::classify_exit(&err), 5, "{err:#}");
        for null in [
            ColumnData::Xml(None),
            ColumnData::Date(None),
            ColumnData::DateTimeOffset(None),
            ColumnData::String(None),
        ] {
            assert_eq!(
                cell_fallthrough(&null).unwrap(),
                RivetValue::Null,
                "{null:?}"
            );
        }
    }

    /// Every data-only `ColumnData` arm, with an INDEPENDENT expectation.
    #[test]
    fn every_data_only_column_data_arm_maps_to_its_documented_value() {
        use std::borrow::Cow;

        let uuid = tiberius::Uuid::from_bytes([
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
            0x0f, 0x10,
        ]);
        let cases: Vec<(&str, ColumnData<'_>, RivetValue)> = vec![
            (
                "bit_true",
                ColumnData::Bit(Some(true)),
                RivetValue::Bool(true),
            ),
            (
                "bit_false",
                ColumnData::Bit(Some(false)),
                RivetValue::Bool(false),
            ),
            ("u8", ColumnData::U8(Some(200)), RivetValue::Int(200)),
            (
                "i16",
                ColumnData::I16(Some(-30_000)),
                RivetValue::Int(-30_000),
            ),
            (
                "i32",
                ColumnData::I32(Some(2_000_000_000)),
                RivetValue::Int(2_000_000_000),
            ),
            (
                "i64",
                ColumnData::I64(Some(9_000_000_000_000_000_000)),
                RivetValue::Int(9_000_000_000_000_000_000),
            ),
            ("f32", ColumnData::F32(Some(0.5)), RivetValue::Float(0.5)),
            (
                "f64",
                ColumnData::F64(Some(-1.25)),
                RivetValue::Float(-1.25),
            ),
            (
                "string",
                ColumnData::String(Some(Cow::Borrowed("héllo"))),
                RivetValue::Bytes("héllo".as_bytes().to_vec()),
            ),
            (
                "guid",
                ColumnData::Guid(Some(uuid)),
                RivetValue::Bytes(vec![
                    0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
                    0x0e, 0x0f, 0x10,
                ]),
            ),
            (
                "binary",
                ColumnData::Binary(Some(Cow::Borrowed(&[0xde, 0xad, 0xbe, 0xef]))),
                RivetValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            ),
            (
                "numeric",
                ColumnData::Numeric(Some(tiberius::numeric::Numeric::new_with_scale(15005, 2))),
                RivetValue::Bytes(b"150.05".to_vec()),
            ),
        ];

        let mut wrong = Vec::new();
        for (label, data, want) in &cases {
            match cell_from_data(data) {
                Some(got) if got == *want => {}
                got => wrong.push(format!("{label}: want {want:?}, got {got:?}")),
            }
        }
        assert!(
            wrong.is_empty(),
            "data-only ColumnData arms diverged from their documented mapping:\n  {}",
            wrong.join("\n  ")
        );

        assert_eq!(cell_from_data(&ColumnData::Bit(None)), None, "NULL defers");
        assert_eq!(
            cell_from_data(&ColumnData::Date(None)),
            None,
            "a temporal arm must NOT be answered from data — it needs the Row"
        );
    }

    /// Pins every arithmetic step of the `time` conversion.
    #[test]
    fn naive_time_to_nanos_pins_every_arithmetic_step() {
        let t = NaiveTime::from_hms_nano_opt(1, 2, 3, 456_789_000).unwrap();
        assert_eq!(naive_time_to_nanos(t), 3723 * 1_000_000_000 + 456_789_000);
        let t = NaiveTime::from_hms_nano_opt(0, 0, 0, 100).unwrap();
        assert_eq!(
            naive_time_to_nanos(t),
            100,
            "the 100ns tick of a time(7) is kept"
        );
        let t = NaiveTime::from_hms_nano_opt(23, 59, 59, 999_999_900).unwrap();
        assert_eq!(naive_time_to_nanos(t), 86_399 * 1_000_000_000 + 999_999_900);
    }

    #[test]
    fn numeric_renders_exact_decimal() {
        assert_eq!(numeric_to_decimal_string(15005, 2), "150.05");
        assert_eq!(numeric_to_decimal_string(-7500, 3), "-7.500");
        assert_eq!(numeric_to_decimal_string(42, 0), "42");

        assert_eq!(
            numeric_to_decimal_string(5, 1),
            "0.5",
            "one digit at scale 1 is the boundary; `<` emits `.5`"
        );
        assert_eq!(numeric_to_decimal_string(-5, 1), "-0.5");
        assert_eq!(numeric_to_decimal_string(5, 3), "0.005");
        assert_eq!(numeric_to_decimal_string(0, 2), "0.00");
        assert_eq!(numeric_to_decimal_string(5, 2), "0.05");
    }

    /// A resume position that is not whole bytes of hex is refused before any connection is made.
    #[test]
    fn a_malformed_resume_lsn_is_refused_before_a_connection() {
        let resumed = |lsn: &str| {
            let resume = Resume {
                from_lsn: Some(lsn.to_string()),
                identity: None,
            };
            let source = SourceLink::alone("sqlserver://u:p@127.0.0.1:1/db", None);
            let cfg = MssqlCdcConfig::of("dbo_t", resume);
            connect_to_resume(source, &cfg).err().unwrap()
        };
        for lsn in ["", "0A1", "0A1G", "0x0A"] {
            crate::error::assert_coded(&resumed(lsn), "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
        }
        let dialled = resumed("0a1B");
        assert_ne!(
            crate::error::code_of(&dialled).map(|c| c.id),
            Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID"),
            "{dialled:#}"
        );
        assert_eq!(after("0a1B"), "sys.fn_cdc_increment_lsn(0x0a1B)");
    }

    /// A captured text no encoding reads is refused by its column with the re-baseline, and another failed poll keeps the setup hint.
    #[test]
    fn a_captured_text_no_encoding_reads_is_refused_with_the_rebaseline() {
        use tiberius::error::Error as E;
        let refused = crate::mssql::cdc::poll_failure(E::InvalidText {
            column: Some("note".to_string()),
        });
        crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
        let said = format!("{refused:#}");
        for part in [
            "column `note` holds a text",
            crate::source::cdc::checkpoint_identity::RECOVER,
        ] {
            assert!(said.contains(part), "{said}");
        }
        let failed = crate::mssql::cdc::poll_failure(E::Protocol("nvarchar".into()));
        crate::error::assert_coded(&failed, "RIVET_SOURCE_QUERY_FAILED", 1);
        assert!(format!("{failed:#}").contains(crate::mssql::cdc::MSSQL_CDC_HINT));
    }

    #[test]
    fn only_the_retention_throw_number_is_a_log_gap() {
        assert!(is_retention_gap(Some(51000)));
        assert!(!is_retention_gap(Some(208)));
        assert!(!is_retention_gap(None));
    }

    #[test]
    fn fill_sql_bounded_pins_max_and_daemon_chases_it() {
        let bounded = fill_sql(Poll {
            ci: "dbo_orders",
            columns: "*",
            from_expr: "sys.fn_cdc_get_min_lsn('dbo_orders')",
            batch: 500,
            bound: Some("0000002f000004d80005"),
        });
        assert!(
            bounded.contains("DECLARE @max binary(10) = 0x0000002f000004d80005;"),
            "bounded poll must pin @max to the open-time LSN: {bounded}"
        );
        assert!(
            !bounded.contains("fn_cdc_get_max_lsn"),
            "bounded poll must not consult the moving max LSN: {bounded}"
        );
        assert!(bounded.contains("@from < @min THROW 51000"));
        assert!(bounded.contains("TOP (500)"));

        let daemon = fill_sql(Poll {
            ci: "dbo_orders",
            columns: "*",
            from_expr: "sys.fn_cdc_increment_lsn(0xabcd)",
            batch: 500,
            bound: None,
        });
        assert!(
            daemon.contains("DECLARE @max binary(10) = sys.fn_cdc_get_max_lsn();"),
            "daemon poll keeps chasing the head: {daemon}"
        );
    }

    /// The poll has no way to move a position up: below the low watermark is always the refusal.
    #[test]
    fn a_position_below_the_low_watermark_always_reaches_the_refusal() {
        let sql = fill_sql(Poll {
            ci: "dbo_orders",
            columns: "*",
            from_expr: "sys.fn_cdc_increment_lsn(0xabcd)",
            batch: 500,
            bound: None,
        });
        assert!(!sql.contains("SET @from"), "no floor: {sql}");
        assert!(
            sql.contains(
                "DECLARE @min binary(10) = (SELECT start_lsn FROM cdc.change_tables WHERE \
                 capture_instance = N'dbo_orders');"
            ),
            "the guard reads the instance's start, which exists before the capture job reaches it: {sql}"
        );
        assert!(
            sql.contains(
                "IF @from IS NOT NULL AND @min IS NOT NULL AND @from < @min THROW 51000, \
                 'rivet cdc: the resume position is older than the SQL Server CDC change-table \
                 retention (the cleanup job removed it). Resuming would silently skip changes. \
                 Re-baseline the stream in one run:"
            ),
            "{sql}"
        );
    }

    const CDC_URL: &str = "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1434/rivet";

    fn cfg(capture_instance: &str) -> MssqlCdcConfig {
        MssqlCdcConfig {
            capture_instance: capture_instance.into(),
            from_lsn: None,
            checkpoint_identity: None,
        }
    }

    /// Run arbitrary T-SQL on a throwaway connection (test setup helper).
    fn exec(sql: &str) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p = crate::mssql::parse_mssql_url(CDC_URL).unwrap();
            let config = crate::mssql::tiberius_config(
                &p.host,
                p.port,
                &p.database,
                &p.user,
                &p.password,
                None,
            )
            .unwrap();
            let mut c = crate::mssql::dial(config, CDC_URL).await.unwrap();
            for batch in sql.split(";\n") {
                if !batch.trim().is_empty() {
                    c.simple_query(batch)
                        .await
                        .unwrap()
                        .into_results()
                        .await
                        .unwrap();
                }
            }
        });
    }

    #[test]
    #[ignore = "live: requires docker compose mssql with SQL Server Agent + CDC enabled"]
    fn streams_change_operations() {
        exec(
            "IF OBJECT_ID('cdc_unit','U') IS NOT NULL DROP TABLE cdc_unit;\n\
             CREATE TABLE cdc_unit (id INT PRIMARY KEY, v INT);\n\
             IF (SELECT is_cdc_enabled FROM sys.databases WHERE name='rivet')=0 EXEC sys.sp_cdc_enable_db;\n\
             IF EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_cdc_unit') \
               EXEC sys.sp_cdc_disable_table @source_schema='dbo',@source_name='cdc_unit',@capture_instance='dbo_cdc_unit';\n\
             EXEC sys.sp_cdc_enable_table @source_schema='dbo',@source_name='cdc_unit',@role_name=NULL,@capture_instance='dbo_cdc_unit',@supports_net_changes=0",
        );
        exec(
            "INSERT INTO cdc_unit VALUES (1,10);\n\
             UPDATE cdc_unit SET v=20 WHERE id=1;\n\
             DELETE FROM cdc_unit WHERE id=1",
        );
        std::thread::sleep(std::time::Duration::from_secs(8));

        let mut s = MssqlChangeStream::open(
            SourceLink::alone(CDC_URL, None),
            &cfg("dbo_cdc_unit"),
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &[],
        )
        .unwrap();
        let mut ops = Vec::new();
        while let Some(ev) = s.next_change() {
            ops.push(ev.unwrap().op);
        }
        exec(
            "EXEC sys.sp_cdc_disable_table @source_schema='dbo',@source_name='cdc_unit',@capture_instance='dbo_cdc_unit'",
        );
        assert_eq!(
            ops,
            vec![ChangeOp::Insert, ChangeOp::Update, ChangeOp::Delete],
            "CDC change table must yield insert(2), update-after(4), delete(1)"
        );
    }

    /// The catalog query is scoped by the capture instance alone, quote-escaped, whatever tables are listed.
    #[test]
    fn the_row_image_query_names_the_capture_instance_and_escapes_it() {
        let sql = row_image_sql("dbo_orders", None);
        assert!(
            sql.contains("WHERE capture_instance = N'dbo_orders'"),
            "{sql}"
        );
        assert!(
            row_image_sql("a'b", None).contains("capture_instance = N'a''b'"),
            "a quote in the instance name is doubled"
        );
    }

    /// The denominator is the table's column count, or the readable count under `columns_from: grants`.
    #[test]
    fn the_row_image_query_counts_against_the_table_or_the_readable_columns() {
        let table = "'/' + CAST((SELECT COUNT(*) FROM sys.columns sc WHERE sc.object_id = @source) AS varchar(12))";
        assert!(row_image_sql("ci", None).contains(table));
        let grants = row_image_sql("ci", Some(2));
        assert!(grants.contains("'/' + CAST(2 AS varchar(12))"), "{grants}");
        assert!(!grants.contains(table), "{grants}");
    }

    /// The numerator counts the table's columns the instance carries by name AND number, so neither a column added after a dropped one nor one added again under its name can pass for it.
    #[test]
    fn the_row_image_query_counts_the_tables_columns_the_instance_carries_by_name() {
        for sql in [row_image_sql("ci", None), row_image_sql("ci", Some(2))] {
            assert!(
                sql.contains(
                    "sc.object_id = @source AND EXISTS (SELECT 1 FROM @captured c \
                     WHERE c.name = sc.name AND c.column_id = sc.column_id)"
                ),
                "{sql}"
            );
            assert!(!sql.contains("GROUP BY"), "{sql}");
        }
    }

    /// Under `columns_from: grants` a capture of exactly the readable columns is whole and any other count is partial.
    #[test]
    fn the_grants_verdict_accepts_a_subset_capture_and_refuses_any_other_count() {
        use crate::source::cdc::RowImage;
        assert!(matches!(
            row_image_verdict(&["t:2/2".into()], &[], true),
            RowImage::Whole
        ));
        for bad in ["t:3/2", "t:1/2"] {
            match row_image_verdict(&[bad.into()], &[], true) {
                RowImage::Partial { why } => assert!(
                    why.contains("do not carry exactly the columns this account may SELECT")
                        && why.contains("@captured_column_list"),
                    "{why}"
                ),
                other @ (RowImage::Whole | RowImage::KeyOnlyDeletes { .. }) => {
                    panic!("{bad} must refuse, got {other:?}")
                }
            }
        }
        assert!(
            matches!(
                row_image_verdict(&["t:2/3".into()], &[], false),
                RowImage::Partial { .. }
            ),
            "without the policy a subset capture is still partial"
        );
    }

    /// #161: both directions of the got/all capture-column verdict.
    #[test]
    fn row_image_verdict_both_directions() {
        use crate::source::cdc::RowImage;
        assert!(matches!(
            row_image_verdict(&["orders_ci:5/5".into(), "garbage".into()], &[], false),
            RowImage::Whole
        ));
        assert!(matches!(
            row_image_verdict(&[], &[], false),
            RowImage::Whole
        ));
        match row_image_verdict(&["t:2/2".into()], &["dbo.t.v".into()], false) {
            RowImage::Partial { why } => assert!(why.contains("dbo.t.v") && why.contains('?')),
            other @ (RowImage::Whole | RowImage::KeyOnlyDeletes { .. }) => {
                panic!("a column in another codepage must refuse, got {other:?}")
            }
        }
        match row_image_verdict(&["orders_ci:3/5".into(), "items_ci:4/4".into()], &[], false) {
            RowImage::Partial { why } => {
                assert!(why.contains("orders_ci (3 of 5 columns)"), "{why}");
                assert!(
                    why.contains("Re-enable the table with the full column list"),
                    "{why}"
                );
                assert!(
                    !why.contains("items_ci"),
                    "complete instance must not be named: {why}"
                );
            }
            other @ (RowImage::Whole | RowImage::KeyOnlyDeletes { .. }) => {
                panic!("partial capture must refuse, got {other:?}")
            }
        }
    }

    /// The pre-baseline refusal asks the column count unless `columns_from: grants` judges the readable columns, and always asks the codepage.
    #[test]
    fn the_partial_image_refusal_counts_columns_without_the_grants_policy_only() {
        let run = |columns: &str, lossy: &[&str], grants: bool| {
            let mut asked = Vec::new();
            let out = refuse_partial_with(
                &mut |sql: String| {
                    let codepage = sql.contains("COLLATIONPROPERTY");
                    asked.push(codepage);
                    Ok(if codepage {
                        lossy.iter().map(|c| c.to_string()).collect()
                    } else {
                        vec![columns.to_string()]
                    })
                },
                "dbo_t",
                grants,
            );
            (out, asked)
        };
        let (out, asked) = run("t:2/3", &[], false);
        let why = format!("{:#}", out.expect_err("a partial capture must refuse"));
        assert!(why.contains("t (2 of 3 columns)"), "{why}");
        assert_eq!(asked, [false, true], "counts columns, then the codepage");
        let (out, asked) = run("t:3/3", &[], false);
        assert!(out.is_ok(), "a full capture passes: {out:?}");
        assert_eq!(asked, [false, true]);
        let (out, asked) = run("t:2/3", &[], true);
        assert!(out.is_ok(), "under grants the column count is not asked");
        assert_eq!(asked, [true], "only the codepage is asked");
        for grants in [false, true] {
            let (out, _) = run("t:3/3", &["dbo.t.v"], grants);
            let why = format!("{:#}", out.expect_err("a lossy codepage must refuse"));
            assert!(why.contains("dbo.t.v"), "{why}");
        }
        for grants in [false, true] {
            let mut deadlocked = |_: String| Err(test_anyhow!("deadlock victim"));
            let why = refuse_partial_with(&mut deadlocked, "dbo_t", grants)
                .expect_err("a question the server did not answer is not a no");
            assert_eq!(why.to_string(), "deadlock victim");
        }
    }

    /// A delete row refuses by code only when it carries a legacy LOB column; the meta columns never count.
    #[test]
    fn a_delete_row_with_a_legacy_lob_column_is_refused_by_code() {
        use tiberius::ColumnType;
        let row = |cols: &[(&str, ColumnType)]| {
            let mut b = Row::builder();
            for (n, t) in cols {
                b = b.column(*n, *t, ColumnData::I32(None));
            }
            b.build()
        };
        for lob in [ColumnType::Text, ColumnType::NText, ColumnType::Image] {
            let r = row(&[("id", ColumnType::Int4), ("body", lob)]);
            let err = refuse_legacy_lob_delete(ChangeOp::Delete, &r, "dbo", "t").unwrap_err();
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some("RIVET_SOURCE_CDC_PREREQUISITE")
            );
            assert!(err.to_string().contains("dbo.t") && err.to_string().contains("body"));
            for op in [ChangeOp::Insert, ChangeOp::Update] {
                assert!(refuse_legacy_lob_delete(op, &r, "dbo", "t").is_ok());
            }
        }
        for kept in [
            ColumnType::BigVarChar,
            ColumnType::NVarchar,
            ColumnType::BigVarBin,
            ColumnType::Xml,
        ] {
            let r = row(&[("id", ColumnType::Int4), ("body", kept)]);
            assert!(refuse_legacy_lob_delete(ChangeOp::Delete, &r, "dbo", "t").is_ok());
        }
        let mixed = row(&[
            ("id", ColumnType::Int4),
            ("t", ColumnType::Text),
            ("v", ColumnType::BigVarChar),
            ("nt", ColumnType::NText),
            ("x", ColumnType::Xml),
            ("im", ColumnType::Image),
        ]);
        let err = refuse_legacy_lob_delete(ChangeOp::Delete, &mixed, "dbo", "t").unwrap_err();
        assert!(
            err.to_string().contains("legacy column(s) t, nt, im:"),
            "{err}"
        );
    }

    /// Every `__$operation` code, both directions.
    #[test]
    fn map_op_maps_the_three_ops_and_skips_the_before_image() {
        assert_eq!(map_op(1), Some(ChangeOp::Delete));
        assert_eq!(map_op(2), Some(ChangeOp::Insert));
        assert_eq!(map_op(4), Some(ChangeOp::Update));
        for skipped in [0, 3, 5, -1, i32::MAX] {
            assert_eq!(
                map_op(skipped),
                None,
                "code {skipped} must be SKIPPED — op 3 is the update before-image \
                 (mapping it doubles every update), and an unknown code mapped to \
                 anything invents an operation"
            );
        }
    }
}

#[cfg(test)]
mod computed_read_tests {
    use crate::mssql::cdc::{formula_at_fault, poll_failure, unless_denied};
    use tiberius::error::{Error, IoErrorKind};

    /// Only the server's refusal of the right to ask is no answer; a failed read stays a failure.
    #[test]
    fn a_failed_catalog_read_is_not_a_missing_right() {
        let ask = |asked: Result<i32, Error>, code: Option<u32>| unless_denied(asked, |_| code);
        let failed = || Err(Error::Protocol("cut short".into()));
        assert_eq!(ask(Ok(7), None).unwrap(), Some(7));
        assert_eq!(ask(failed(), Some(229)).unwrap(), None);
        for code in [None, Some(1205)] {
            let said = format!("{:#}", ask(failed(), code).unwrap_err());
            assert!(said.contains("cut short"), "{code:?}: {said}");
        }
    }

    /// The formulas are blamed only for a lasting failure that the same read without them does not have.
    #[test]
    fn a_formula_is_blamed_only_when_the_read_without_it_succeeds() {
        let lasting = || poll_failure(Error::Protocol("no such column".into()));
        let passing = || {
            poll_failure(Error::Io {
                kind: IoErrorKind::ConnectionReset,
                message: "connection reset by peer".into(),
            })
        };
        assert!(formula_at_fault(&["x"], &lasting(), || true));
        assert!(!formula_at_fault(&["x"], &lasting(), || false));
        assert!(!formula_at_fault(&["x"], &passing(), || true));
        assert!(!formula_at_fault(&[], &lasting(), || true));
    }
}

#[cfg(test)]
mod window_tests {
    use crate::mssql::capture_lag::Types;
    use crate::mssql::cdc::{Relation, TypeWatch, Window, bound_of, last_position};
    use crate::mssql::computed_columns::Captured;

    /// The first poll reads from the instance's low end, a later one after the last change read, and an empty batch ends the drain.
    #[test]
    fn a_poll_reads_on_from_the_last_change() {
        let mut window = Window {
            from_lsn: None,
            bound: Some("0f".into()),
            head: Some("0d".into()),
            batch_limit: 7,
            exhausted: false,
        };
        let first = window.poll_sql("dbo_t", "*");
        assert!(
            first.contains("sys.fn_cdc_get_min_lsn(N'dbo_t')"),
            "{first}"
        );
        let odd = window.poll_sql("a ]b'ß", "*");
        assert!(
            odd.contains("cdc.[fn_cdc_get_all_changes_a ]]b'ß](@from"),
            "{odd}"
        );
        assert!(odd.contains("capture_instance = N'a ]b''ß')"), "{odd}");
        assert!(first.contains("0x0f") && first.contains('7'), "{first}");
        window.advance(Some("0a".into()));
        let next = window.poll_sql("dbo_t", "*");
        assert!(next.contains("sys.fn_cdc_increment_lsn(0x0a)"), "{next}");
        assert!(!window.exhausted);
        window.advance(None);
        assert!(window.exhausted && window.from_lsn.as_deref() == Some("0a"));
        window.bound = None;
        let unbounded = window.poll_sql("dbo_t", "*");
        assert!(
            unbounded.contains("0x0d"),
            "to the log end it saw: {unbounded}"
        );
    }

    /// A configured name, bare or with its schema, means the captured table and no other.
    #[test]
    fn a_relation_answers_to_its_configured_names() {
        let relation = Relation {
            capture_instance: "dbo_t".into(),
            schema: "dbo".into(),
            table: "t".into(),
        };
        for (configured, is) in [("t", true), ("dbo.t", true), ("u", false), ("x.t", false)] {
            assert_eq!(relation.is(configured), is, "{configured}");
        }
    }

    /// A config that names no table takes the instance; one that names tables has to name the captured one.
    #[test]
    fn an_instance_of_none_of_the_configured_tables_is_refused() {
        let relation = Relation {
            capture_instance: "dbo_t".into(),
            schema: "dbo".into(),
            table: "t".into(),
        };
        let ask = |tables: &[&str]| {
            let tables: Vec<String> = tables.iter().map(|t| (*t).to_string()).collect();
            relation.refuse_unless_one_of(&tables)
        };
        ask(&[]).unwrap();
        ask(&["u", "dbo.t"]).unwrap();
        let err = ask(&["u"]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH", 1);
    }

    /// The end of a bounded run is whole bytes of hex, bare and lower-case, or the run stops.
    #[test]
    fn a_malformed_log_end_is_refused() {
        let ask = |max: &str| bound_of(Some(max.to_string()));
        assert_eq!(ask("0x00AB12").unwrap().as_deref(), Some("00ab12"));
        assert_eq!(bound_of(None).unwrap(), None);
        for bad in ["", "0x", "0x0ab", "0x0g", "zz"] {
            assert!(ask(bad).is_err(), "{bad:?}");
        }
    }

    /// A poll ends at the position of its last row, so the next poll reads on from there.
    #[test]
    fn a_poll_ends_at_its_last_row() {
        let read = |lsns: &[&str]| {
            let lsns = lsns.iter().map(|l| (*l).to_string());
            lsns.fold(None, last_position)
        };
        assert_eq!(read(&["0a", "0b"]).as_deref(), Some("0b"));
        assert_eq!(read(&["0a", ""]).as_deref(), Some("0a"));
        assert_eq!(read(&[]), None);
    }

    /// The rows of a poll are trusted only when the types did not move since the last one and the capture job is behind on none.
    #[test]
    fn a_poll_is_settled_when_no_type_moved_and_none_lags() {
        let types = |behind: &[&str], all: &str| {
            let behind = behind.iter().map(|b| (*b).to_string()).collect();
            let all = vec![all.to_string()];
            Some(Types {
                behind,
                all,
                captured: Captured::default(),
                variants: false,
            })
        };
        let mut watch = TypeWatch {
            seen: types(&[], "a int"),
            unread: false,
        };
        assert_eq!(watch.compare(types(&[], "a int")), (false, true));
        assert_eq!(watch.compare(types(&[], "a bigint")), (false, false));
        assert_eq!(watch.compare(types(&[], "a bigint")), (false, true));
        assert_eq!(watch.compare(types(&["a"], "a text")), (true, false));
        assert_eq!(watch.compare(types(&["a"], "a text")), (true, false));
        assert_eq!(watch.compare(None), (false, false));
        assert_eq!(watch.compare(None), (false, true));
    }
}

#[cfg(test)]
mod identity_tests {
    use crate::mssql::cdc::{DbIdentity, identity_verdict, with_identity};
    use crate::source::cdc::Position;
    use crate::source::cdc::checkpoint_identity::IdentityVerdict;

    fn id(family: &str, fork: &str) -> DbIdentity {
        DbIdentity {
            family: family.into(),
            fork: fork.into(),
        }
    }

    #[test]
    fn a_resume_is_refused_on_another_database_or_a_rewound_log_and_only_then() {
        let here = id("F1", "K1");
        assert_eq!(
            identity_verdict(Some(&here), Some(&here)),
            IdentityVerdict::Ok
        );
        let IdentityVerdict::Foreign(why) = identity_verdict(Some(&here), Some(&id("F2", "K1")))
        else {
            panic!("another family must refuse");
        };
        assert!(why.starts_with("mssql cdc: this checkpoint was written against a different database (family F1, the connection's is F2)"), "{why}");
        let IdentityVerdict::Foreign(why) = identity_verdict(Some(&here), Some(&id("F1", "K2")))
        else {
            panic!("another fork must refuse");
        };
        assert!(why.starts_with("mssql cdc: this database was restored from a backup since the checkpoint was written (recovery fork K1 is now K2)"), "{why}");
        assert!(matches!(
            identity_verdict(None, Some(&here)),
            IdentityVerdict::Unverifiable(w) if w.contains("carries no database identity")
        ));
        assert!(matches!(
            identity_verdict(Some(&here), None),
            IdentityVerdict::Unverifiable(w) if w.contains("cannot read sys.database_recovery_status")
        ));
    }

    #[test]
    fn a_foreign_or_rewound_checkpoint_refuses_with_exit_5_and_the_anchor_first_order() {
        let here = id("F1", "K1");
        for server in [id("F2", "K1"), id("F1", "K2")] {
            let err = identity_verdict(Some(&here), Some(&server))
                .enforce()
                .unwrap_err();
            assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
            );
            assert!(
                err.to_string()
                    .ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "{err}"
            );
        }
    }

    #[test]
    fn a_checkpoint_records_the_identity_and_reads_it_back() {
        let pos = Position::new(serde_json::json!({ "lsn": "0a0b", "pinned": true }));
        let saved = with_identity(&pos, Some(&id("F1", "K1")));
        assert_eq!(
            saved.json(),
            &serde_json::json!({ "lsn": "0a0b", "pinned": true, "family_guid": "F1", "recovery_fork_guid": "K1" })
        );
        assert_eq!(DbIdentity::from_checkpoint(&saved), Some(id("F1", "K1")));
        assert_eq!(
            with_identity(&pos, None).0,
            pos.0,
            "no identity leaves the position as is"
        );
        assert_eq!(DbIdentity::from_checkpoint(&pos), None);
    }
}

#[cfg(test)]
mod engine_interface_tests {
    use crate::mssql::MssqlEngine;
    use crate::mssql::cdc;
    use crate::mssql::cdc::MSSQL_CDC_HINT;
    use crate::source::cdc::*;

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(MSSQL_CDC_HINT);
    }

    #[test]
    fn mssql_cdc_open_names_the_refused_port() {
        let open = cdc::MssqlChangeStream::from_url(
            crate::source::engine_interface::SourceLink::alone(
                "sqlserver://u:p@127.0.0.1:1/db",
                None,
            ),
            "dbo_t",
            cdc::resume_from_checkpoint(None, "").unwrap(),
            PeekBound::Unbounded,
            DrainMode::Continuous,
            &[],
            None,
            None,
        );
        assert_names_refused_port(open.map(drop), MSSQL_CDC_HINT);
    }

    #[test]
    fn the_partial_image_refusal_reaches_the_server_it_asks() {
        let asked = cdc::refuse_unmet_prerequisites(
            crate::source::engine_interface::SourceLink::alone(
                "sqlserver://u:p@127.0.0.1:1/db",
                None,
            ),
            "ci",
            &[],
            false,
        );
        assert_names_refused_port(asked, MSSQL_CDC_HINT);
    }

    /// A CA file is read only where the certificate is verified with it.
    #[test]
    fn a_ca_file_the_login_does_not_use_is_not_read() {
        use crate::config::{TlsConfig, TlsMode};
        let under = |mode, accept_invalid_certs| {
            let ca_file = Some("/nope/ca.pem".to_string());
            let tls = TlsConfig {
                mode,
                ca_file,
                accept_invalid_certs,
                ..Default::default()
            };
            crate::mssql::tiberius_config("h", 1433, "d", "u", &"p".into(), Some(&tls)).map(drop)
        };
        assert!(under(TlsMode::Require, false).is_ok());
        assert!(under(TlsMode::VerifyFull, true).is_ok());
        let refused = under(TlsMode::VerifyFull, false).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_CONFIG_TLS_CA_INVALID", 1);
    }

    #[test]
    fn tiberius_config_dials_the_host_and_port_it_was_given() {
        let c = crate::mssql::tiberius_config("db.example", 14330, "d", "u", &"p".into(), None)
            .unwrap();
        assert_eq!(c.get_addr(), "db.example:14330");
    }

    #[test]
    fn a_missing_mssql_capture_instance_names_the_config_key() {
        let cfg = CdcConfig {
            config_dir: std::path::PathBuf::from("."),
            url: "sqlserver://sa:x@127.0.0.1:1/rivet".into(),
            checkpoint: None,
            drain: DrainMode::BoundedAtOpen,
            tls: None,
            opts: CdcOpts::of(crate::config::SourceType::Mssql, Vec::new()),
        };
        let err = match create_change_stream(
            &MssqlEngine,
            &cfg,
            &crate::source::engine_interface::NothingKept,
            PeekBound::Unbounded,
        ) {
            Ok(_) => panic!("no capture instance must error"),
            Err(e) => format!("{e:#}"),
        };
        assert!(
            err.contains("set `cdc.capture_instance:` on the export"),
            "{err}"
        );
    }
}
