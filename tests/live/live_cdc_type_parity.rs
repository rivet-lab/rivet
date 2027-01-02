//! The batch-equals-CDC contract, generated from `docs/type-capability-matrix.yaml`
//! (ADR-0038 CP9, CP12). Per engine, one table holds a column for every ledger row,
//! seeded with the row's samples; CDC runs `initial: snapshot`, then every column is
//! rewritten and the samples inserted again, a second run captures that, and a batch run
//! reads the final state. One DuckDB session then reads every stage it can reach — the
//! source (ATTACHed read-only), the batch parts, the CDC snapshot and stream parts, the
//! CDC final image, and both runs' state DBs — and grades, per column: the delivered type,
//! each value as full-precision text, and COUNT(*), COUNT(col), COUNT(DISTINCT col).

use std::collections::BTreeMap;
use std::path::Path;

use rivet::config::SourceType;
use rivet::types::kind::CommonKind;
use rivet_core::facade::types::target::ExportTarget;

use crate::common::need::*;
use crate::common::*;
use crate::live_type_fidelity::delivery_of;

#[derive(Clone, Debug, Default, PartialEq)]
struct Render {
    /// The column as text on the source's own client — only for an engine DuckDB cannot attach.
    source: Option<String>,
    /// The column as text in DuckDB, applied identically to every stage DuckDB reads.
    duck: Option<String>,
    /// The column rendered by the source server itself, read through DuckDB's passthrough, where the scanner would narrow it.
    server: Option<String>,
    canon: Option<String>,
}

#[derive(Clone, Debug)]
struct Row {
    native: String,
    sample: Vec<String>,
    delivery: String,
    render: Render,
    /// Why rivet misses this row's ADR target today; the row must keep failing until the named step fixes it.
    known_defect: Option<String>,
    /// Beside a known_defect: the delivery rivet ships today (the driver fails on any third type).
    today_delivery: Option<String>,
    /// Samples (`NULL` for a NULL cell) whose value differs from the source today: a known_defect's value class.
    defect_samples: Vec<String>,
    /// The ClickHouse column type `rivet load` builds for this row.
    clickhouse: Option<String>,
    /// Beside a marker: the ClickHouse type `rivet load` builds today.
    today_clickhouse: Option<String>,
    /// Like `known_defect`, for the ClickHouse stage alone.
    clickhouse_defect: Option<String>,
    /// Like `defect_samples`, for the ClickHouse stage alone.
    clickhouse_defect_samples: Vec<String>,
    /// Today's behaviour of the row: the batch run refuses the column by name.
    refuses: bool,
}

#[derive(Clone)]
struct Ledger {
    setup: Vec<String>,
    rows: Vec<Row>,
}

/// A row's render: each key it names, a `null` included, overrides what its delivery determines (`renders:`), as the rig oracle merges them.
fn render(r: &serde_yaml_ng::Value, base: &serde_yaml_ng::Value) -> Render {
    let s = |v: &serde_yaml_ng::Value| v.as_str().map(str::to_string);
    let k = |key: &str| r.get(key).map_or_else(|| s(&base[key]), s);
    Render {
        source: k("source"),
        duck: k("duck"),
        server: k("server"),
        canon: k("canon"),
    }
}

#[test]
fn a_render_key_set_to_null_drops_the_delivery_render() {
    let yaml = |t: &str| serde_yaml_ng::from_str::<serde_yaml_ng::Value>(t).unwrap();
    let base = yaml("{source: 'RAWTOHEX({c})', duck: 'upper(hex({c}))'}");
    let long_raw = render(&yaml("{source: null}"), &base);
    assert_eq!(
        long_raw.source, None,
        "LONG RAW cannot take RAWTOHEX (ORA-00997)"
    );
    assert_eq!(long_raw.duck.as_deref(), Some("upper(hex({c}))"));
    assert_eq!(
        render(&serde_yaml_ng::Value::Null, &base).source.as_deref(),
        Some("RAWTOHEX({c})")
    );
}

/// The ledger's rows for `engine` whose `cdc:` verdict is `exact`, graded alike in both modes; a row the change stream refuses is graded by the release oracle's CDC grid.
fn ledger(engine: &str) -> Ledger {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/type-capability-matrix.yaml");
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let e = &doc["engines"][engine];
    let s = |v: &serde_yaml_ng::Value| v.as_str().map(str::to_string);
    let list = |v: &serde_yaml_ng::Value| -> Vec<String> {
        v.as_sequence()
            .map(|l| l.iter().map(|x| s(x).expect("string")).collect())
            .unwrap_or_default()
    };
    let rows = e["rows"]
        .as_sequence()
        .unwrap_or_else(|| panic!("engines.{engine}.rows is not a list"))
        .iter()
        .filter(|r| !r["delivery"].is_null())
        .filter(|r| match r["cdc"].as_str() {
            Some("exact") => true,
            Some(v) if v.starts_with("refuse:") => false,
            other => panic!(
                "engines.{engine}.rows[{}]: a delivering row needs `cdc: exact` or `cdc: refuse:CODE`, got {other:?}",
                r["native_type"].as_str().unwrap_or("?")
            ),
        })
        .map(|r| {
            let native = s(&r["native_type"]).expect("native_type");
            let ch = type_legs::leg_defect(engine, &native, ExportTarget::ClickHouse);
            let derived = type_legs::row_leg(r, ExportTarget::ClickHouse).map(|(_, t)| t);
            Row {
                native,
                sample: r["sample"]
                    .as_sequence()
                    .expect("sample")
                    .iter()
                    .map(|v| s(v).expect("sample literal"))
                    .collect(),
                delivery: s(&r["delivery"]).expect("delivery"),
                // A known_defect row is graded at full precision for what it delivers today.
                render: if r["today_render"].is_null() {
                    render(
                        &r["render"],
                        &e["renders"][r["delivery"].as_str().unwrap_or("")],
                    )
                } else {
                    render(&r["today_render"], &serde_yaml_ng::Value::Null)
                },
                known_defect: s(&r["known_defect"]),
                today_delivery: s(&r["today_delivery"]),
                defect_samples: list(&r["defect_samples"]),
                clickhouse: ch.as_ref().map(|d| d.ideal.clone()).or(derived.clone()),
                today_clickhouse: match ch {
                    Some(_) => derived,
                    None => type_legs::row_leg_today(r, ExportTarget::ClickHouse),
                },
                clickhouse_defect: ch.as_ref().map(|d| format!("{}: {}", d.since, d.reason)),
                clickhouse_defect_samples: ch.map(|d| d.defect_samples).unwrap_or_default(),
                refuses: r["refuses"].is_string(),
            }
        })
        .collect();
    Ledger {
        setup: e["setup"]
            .as_sequence()
            .map(|v| v.iter().filter_map(s).collect())
            .unwrap_or_default(),
        rows: holding_every_kind(engine, rows),
    }
}

/// Whether a ledger row delivered as `delivery` is a column read as `kind`.
fn is_of(kind: CommonKind, delivery: &str) -> bool {
    if kind == CommonKind::Interval {
        return delivery == "iso8601_duration";
    }
    let long_time = kind == CommonKind::Time && delivery == "time_beyond_day";
    long_time || delivery.starts_with(delivery_of(kind).2)
}

/// `rows`, once every common kind the change stream of `engine` captures has a row among them.
fn holding_every_kind(engine: &str, rows: Vec<Row>) -> Vec<Row> {
    let source = SourceType::ALL.iter().find(|s| s.label() == engine);
    let kinds = rivet::engines::of(*source.expect("an engine of the ledger"))
        .types()
        .cdc_common_kinds();
    let missing: Vec<CommonKind> = kinds
        .into_iter()
        .filter(|&k| !rows.iter().any(|r| is_of(k, &r.delivery)))
        .collect();
    assert!(
        missing.is_empty(),
        "engines.{engine}: the change stream captures {missing:?} and no row delivers it"
    );
    rows
}

/// `render.duck` for a type DuckDB cannot read exactly (Decimal256 reads as DOUBLE, ADR-0038 CP11).
const ARROW: &str = "arrow";

/// The ledger row `native` of `engine` as the column a `columns: {C: timestamp}` override delivers: Timestamp(µs), the digits past the sixth cut.
#[cfg(feature = "oracle")]
fn declared_timestamp_row(engine: &str, native: &str) -> Row {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/type-capability-matrix.yaml");
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let r = doc["engines"][engine]["rows"]
        .as_sequence()
        .unwrap_or_else(|| panic!("engines.{engine}.rows is not a list"))
        .iter()
        .find(|r| r["native_type"].as_str() == Some(native))
        .unwrap_or_else(|| panic!("engines.{engine}: no ledger row {native}"));
    Row {
        native: native.to_string(),
        sample: r["sample"]
            .as_sequence()
            .expect("sample")
            .iter()
            .map(|v| v.as_str().expect("sample literal").to_string())
            .collect(),
        delivery: "Timestamp(µs)".to_string(),
        render: Render {
            source: Some(
                "SUBSTR(TO_CHAR({c}, 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF9'), 1, 27)".to_string(),
            ),
            duck: Some("strftime({c}, '%Y-%m-%dT%H:%M:%S.%f')".to_string()),
            server: None,
            canon: Some("timestamp".to_string()),
        },
        known_defect: None,
        today_delivery: None,
        defect_samples: Vec::new(),
        clickhouse: Some("Nullable(DateTime64(6, 'UTC'))".to_string()),
        today_clickhouse: None,
        clickhouse_defect: None,
        clickhouse_defect_samples: Vec::new(),
        refuses: false,
    }
}

/// The ledger without the rows batch refuses today, and those rows.
fn split_refused(lg: Ledger) -> (Ledger, Vec<Row>) {
    let (refused, rows) = lg.rows.into_iter().partition(|r| r.refuses);
    (
        Ledger {
            setup: lg.setup,
            rows,
        },
        refused,
    )
}

/// The ledger without the rows ClickHouse loads as an `Array`, and those rows: a NULL list is refused at load.
fn split_lists(lg: Ledger) -> (Ledger, Vec<Row>) {
    let (lists, rows) = lg.rows.into_iter().partition(|r| {
        r.clickhouse
            .as_deref()
            .is_some_and(|t| t.starts_with("Array("))
    });
    (
        Ledger {
            setup: lg.setup,
            rows,
        },
        lists,
    )
}

/// Load a warehouse export that holds NULL lists and assert the one coded refusal that names the list column.
fn assert_null_list_refused(w: &Warehouse) {
    let out = w
        .rig
        .load_args_env(&[], &[(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    assert_refused(
        &out,
        Refused::by_code("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", 5),
    );
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        said.contains("holds a NULL list, and a ClickHouse Array cannot be NULL"),
        "the refusal must name the NULL list: {said}"
    );
}

/// How the verdict reads the source.
enum Source<'a> {
    /// ATTACHed READ_ONLY in the verdict's own DuckDB session, with the engine's scanner settings and passthrough.
    Attach {
        engine: OracleEngine,
        database: &'static str,
    },
    /// No DuckDB scanner (Oracle): the database renders its own values through its client.
    #[cfg_attr(not(feature = "oracle"), allow(dead_code))]
    Client {
        text_rows: &'a dyn Fn(&str) -> Vec<Vec<Option<String>>>,
        render: &'static str,
    },
}

/// What one engine needs from its test: SQL against the source and the two rigs.
struct Stand<'a> {
    engine: &'static str,
    /// The table as DML names it.
    table: String,
    /// The table as the source catalog names it (DuckDB's ATTACH, the census).
    bare: String,
    exec: &'a dyn Fn(&str),
    source: Source<'a>,
    /// Called with the number of change rows the DML produced (SQL Server waits on its capture job).
    settle: &'a dyn Fn(i64),
    /// Both rigs carry `census_oracle()`: their parts and state DBs are visible to DuckDB.
    cdc: Rig,
    batch: Rig,
    /// A second CDC export into the fake-gcs bucket that `rivet load` puts into ClickHouse.
    warehouse: Option<Warehouse>,
}

/// A rig loaded into a scratch ClickHouse database, dropped on drop.
struct Warehouse {
    rig: Rig,
    db: String,
    view: String,
    /// The source folds bare names up, so the loaded columns are upper case.
    folded: bool,
}

impl Warehouse {
    /// The relation the queries read: the dedup view, or a lower-cased view over it where the source folds names up.
    fn rel(&self) -> String {
        if self.folded {
            format!("{}_lc", self.view)
        } else {
            self.view.clone()
        }
    }

    /// Lower-case view over a loaded table, whose server-folded names ClickHouse reads case-sensitively.
    fn lower_view(&self) {
        let cols: Vec<String> = clickhouse_run_sql_json(&format!(
            "SELECT name FROM system.columns WHERE database = '{}' AND table = '{}' ORDER BY position",
            self.db, self.view
        ))
        .iter()
        .map(|r| {
            let n = r["name"].as_str().expect("column name");
            format!("`{n}` AS `{}`", n.to_lowercase())
        })
        .collect();
        assert!(
            !cols.is_empty(),
            "no loaded table {}.{}",
            self.db,
            self.view
        );
        clickhouse_run_sql_json(&format!(
            "CREATE OR REPLACE VIEW {}.{} AS SELECT {} FROM {}.`{}`",
            self.db,
            self.rel(),
            cols.join(", "),
            self.db,
            self.view
        ));
    }

    /// The `WHERE` that keeps only live rows of the loaded relation.
    fn live() -> &'static str {
        " WHERE NOT __is_deleted"
    }
}

impl Drop for Warehouse {
    fn drop(&mut self) {
        let _ = std::panic::catch_unwind(|| {
            clickhouse_run_sql_json(&format!("DROP DATABASE IF EXISTS {}", self.db))
        });
    }
}

const CH_BUCKET: &str = "rivet-qa-ledger-parity";
const CH_PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

/// `rig` exporting to the fake-gcs bucket as `<view>_wh` and loading into a fresh ClickHouse database; the view is named `view`.
fn warehouse(rig: Rig, view: &str) -> Warehouse {
    warehouse_of(rig, view, "id")
}

/// The shared wiring of [`warehouse`] and the Oracle leg, whose `pk` is spelled `ID`.
fn warehouse_of(rig: Rig, view: &str, pk: &str) -> Warehouse {
    ensure_gcs_bucket(CH_BUCKET);
    let db = unique_name("ledger_ch");
    clickhouse_run_sql_json(&format!("CREATE DATABASE {db}"));
    let rig = rig
        .cdc("initial: snapshot")
        .export_named(&format!("{view}_wh"))
        .dest_gcs(CH_BUCKET, &unique_name("ledger"), FAKE_GCS_ENDPOINT)
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: {db}, \
             user: {CLICKHOUSE_USER}, password_env: {CH_PASSWORD_ENV}, pk: [{pk}] }}"
        ));
    Warehouse {
        rig,
        db,
        view: view.to_string(),
        folded: pk == "ID",
    }
}

/// Run the CDC export (and the warehouse export beside it).
fn capture(st: &Stand<'_>) {
    st.cdc.run_ok();
    if let Some(w) = &st.warehouse {
        w.rig.run_ok();
    }
}

/// `rivet load` of the warehouse export into ClickHouse.
fn load(st: &Stand<'_>) {
    if let Some(w) = &st.warehouse {
        w.rig
            .load_ok(&[], &[(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
        if w.folded {
            w.lower_view();
        }
    }
}

/// `sql` against the stand's ClickHouse as a DuckDB relation (Parquet over httpfs, from inside the DuckDB container).
fn clickhouse_relation(sql: &str) -> String {
    let q: String = format!("{sql} FORMAT Parquet")
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    let addr = clickhouse_http_addr_from_duckdb();
    format!(
        "read_parquet('http://{CLICKHOUSE_USER}:{CLICKHOUSE_PASSWORD}@{addr}/\
         ?output_format_parquet_string_as_string=0&query={q}')"
    )
}

/// Whether a delivery is a timestamp without a zone.
fn naive_ts(delivery: &str) -> bool {
    delivery.starts_with("Timestamp(") && !delivery.contains(',')
}

/// The session time zone of the warehouse leg that reads naive timestamps as ClickHouse's own text.
const CH_SESSION_TZ: &str = "Asia/Tokyo";

/// The loaded view as DuckDB reads it, re-typed to each row's delivery (text from the bytes a ClickHouse `String` travels as, UUID from its text, time of day from its decimal seconds, a naive timestamp from Parquet's UTC, or with `as_text` from ClickHouse's own text under a non-UTC session); a column `ns` names keeps every digit as text.
fn warehouse_relation(
    rows: &[Row],
    w: &Warehouse,
    as_text: bool,
    ns: &[Option<arrow::datatypes::DataType>],
) -> String {
    use arrow::datatypes::DataType;
    let ns_ts = |k: usize| matches!(ns[k], Some(DataType::Timestamp(..)));
    let naive = |r: &Row| as_text && naive_ts(&r.delivery);
    let ch_text: Vec<String> = rows
        .iter()
        .zip(columns(rows))
        .enumerate()
        .filter_map(|(k, (r, c))| {
            if naive(r) || r.delivery == "arrow.uuid" {
                Some(format!("toString({c}) AS {c}"))
            } else if r.delivery == "List(arrow.uuid)" {
                Some(format!("arrayMap(x -> toString(x), {c}) AS {c}"))
            } else if ns_ts(k) {
                Some(format!("toString({c}, 'UTC') AS {c}"))
            } else {
                None
            }
        })
        .collect();
    let text: Vec<String> = rows
        .iter()
        .zip(columns(rows))
        .enumerate()
        .filter_map(|(k, (r, c))| {
            let d = r.delivery.as_str();
            let e = if ns_ts(k) {
                format!("decode({c})")
            } else if ns[k].is_some() {
                format!(
                    "CAST(TIME '00:00:00' + to_seconds(CAST(floor({c}) AS BIGINT)) AS VARCHAR) \
                     || '.' || split_part(CAST({c} AS VARCHAR), '.', 2)"
                )
            } else if d == "Utf8"
                || d == "arrow.json"
                || d.starts_with(|c: char| c.is_ascii_lowercase()) && !d.starts_with("arrow.")
            {
                format!("decode({c})")
            } else if d == "List(Utf8)" {
                format!("list_transform({c}, x -> decode(x))")
            } else if d == "List(arrow.uuid)" {
                format!("list_transform({c}, x -> CAST(decode(x) AS UUID))")
            } else if d == "List(Time64(µs))" {
                format!(
                    "list_transform({c}, x -> TIME '00:00:00' + to_microseconds(CAST(x * 1000000 AS BIGINT)))"
                )
            } else if d.starts_with("List(Timestamp(") && !d.contains(',') {
                format!("list_transform({c}, x -> CAST(x AS TIMESTAMP))")
            } else if d == "arrow.uuid" {
                format!("CAST(decode({c}) AS UUID)")
            } else if naive(r) {
                format!("CAST(decode({c}) AS TIMESTAMP)")
            } else if naive_ts(d) {
                format!("CAST({c} AS TIMESTAMP)")
            } else if d.starts_with("Time64(") {
                format!("TIME '00:00:00' + to_microseconds(CAST({c} * 1000000 AS BIGINT))")
            } else {
                return None;
            };
            Some(format!("{e} AS {c}"))
        })
        .collect();
    let settings = if rows.iter().any(naive) {
        format!(" SETTINGS session_timezone = '{CH_SESSION_TZ}'")
    } else {
        String::new()
    };
    let from = clickhouse_relation(&if ch_text.is_empty() {
        format!("SELECT * FROM {}.{}{}", w.db, w.rel(), Warehouse::live())
    } else {
        format!(
            "SELECT * REPLACE ({}) FROM {}.{}{}{settings}",
            ch_text.join(", "),
            w.db,
            w.rel(),
            Warehouse::live()
        )
    });
    if text.is_empty() {
        from
    } else {
        format!("(SELECT * REPLACE ({}) FROM {from})", text.join(", "))
    }
}

type Cells = BTreeMap<i64, Vec<Option<String>>>;

/// Rows of `[id, cells...]` keyed by id; an id seen twice is a failure.
fn keyed(rows: Vec<Vec<Option<String>>>) -> Cells {
    rows.into_iter()
        .map(|mut r| {
            let id = canon_num(r.remove(0).as_deref().expect("id"))
                .parse()
                .expect("integer id");
            (id, r)
        })
        .fold(Cells::new(), |mut m, (id, r)| {
            assert!(m.insert(id, r).is_none(), "id {id} read twice");
            m
        })
}

/// The `{columns, rows}` of one named query as optional strings.
fn cells(v: &serde_json::Value) -> Vec<Vec<Option<String>>> {
    v["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("duckdb: {v}"))
        .iter()
        .map(|r| {
            r.as_array()
                .unwrap()
                .iter()
                .map(|c| c.as_str().map(str::to_string))
                .collect()
        })
        .collect()
}

/// Arrow's own display of `cols` (all nine digits where `ns_text` applies) in every part under `dir` (only rows whose `__op` is in `ops`, when given), keyed by id.
fn arrow_cells(dir: &Path, cols: &[String], ops: Option<&[&str]>) -> Cells {
    use arrow::util::display::array_value_to_string;
    let mut out = Cells::new();
    for b in read_all_parts(dir) {
        let col = |name: &str| {
            let i = (0..b.num_columns())
                .find(|&i| b.schema().field(i).name().eq_ignore_ascii_case(name))
                .unwrap_or_else(|| panic!("{name} missing under {}", dir.display()));
            b.column(i).clone()
        };
        let (ids, op) = (col("id"), ops.map(|_| col("__op")));
        let vals: Vec<_> = cols.iter().map(|c| col(c)).collect();
        for r in 0..b.num_rows() {
            if op.as_ref().is_some_and(|o| {
                !ops.unwrap()
                    .contains(&array_value_to_string(o, r).unwrap().as_str())
            }) {
                continue;
            }
            let id = canon_num(&array_value_to_string(&ids, r).unwrap())
                .parse()
                .unwrap();
            let row = vals
                .iter()
                .map(|a| {
                    (!a.is_null(r)).then(|| {
                        ns_text(a, r).unwrap_or_else(|| array_value_to_string(a, r).unwrap())
                    })
                })
                .collect();
            assert!(
                out.insert(id, row).is_none(),
                "id {id} twice under {}",
                dir.display()
            );
        }
    }
    out
}

/// The Arrow schema every parquet part under `dir` shares.
fn schema(dir: &Path) -> arrow::datatypes::SchemaRef {
    let mut out: Option<arrow::datatypes::SchemaRef> = None;
    for p in std::fs::read_dir(dir).unwrap().flatten().map(|e| e.path()) {
        if p.extension().is_none_or(|x| x != "parquet") {
            continue;
        }
        let s = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(&p).unwrap(),
        )
        .unwrap()
        .schema()
        .clone();
        if let Some(prev) = &out {
            assert_eq!(
                prev,
                &s,
                "parts under {} disagree on the schema",
                dir.display()
            );
        }
        out = Some(s);
    }
    out.unwrap_or_else(|| panic!("no parquet part under {}", dir.display()))
}

/// A field's delivery as the ledger spells it: TextForm label, extension name, or Arrow type.
fn delivered(schema: &arrow::datatypes::Schema, col: &str) -> String {
    let Some(f) = schema
        .fields()
        .iter()
        .find(|f| f.name().eq_ignore_ascii_case(col))
    else {
        return "<missing>".into();
    };
    let md = f.metadata();
    if let Some(form) = md.get("rivet.text_form") {
        return {
            let other = f.data_type();
            if let arrow::datatypes::DataType::Utf8 = other {
                form.clone()
            } else {
                format!("{form} on {other}")
            }
        };
    }
    if let Some(ext) = md.get("ARROW:extension:name") {
        return ext.clone();
    }
    if let arrow::datatypes::DataType::List(item) = f.data_type()
        && let Some(ext) = item.metadata().get("ARROW:extension:name")
    {
        return format!("List({ext})");
    }
    f.data_type().to_string()
}

/// A field's Arrow type when it is nanosecond time: Time64(ns) or Timestamp(ns, any zone).
fn ns_type(schema: &arrow::datatypes::Schema, col: &str) -> Option<arrow::datatypes::DataType> {
    use arrow::datatypes::{DataType, TimeUnit};
    let f = schema
        .fields()
        .iter()
        .find(|f| f.name().eq_ignore_ascii_case(col))?;
    matches!(
        f.data_type(),
        DataType::Time64(TimeUnit::Nanosecond) | DataType::Timestamp(TimeUnit::Nanosecond, _)
    )
    .then(|| f.data_type().clone())
}

/// Whether DuckDB 1.5.5 reads the field at microseconds: Time64(ns) and Timestamp(ns, <zone>) (measured; only a zoneless Timestamp(ns) reads exactly).
fn duck_narrows(schema: &arrow::datatypes::Schema, col: &str) -> bool {
    matches!(
        ns_type(schema, col),
        Some(
            arrow::datatypes::DataType::Time64(_)
                | arrow::datatypes::DataType::Timestamp(_, Some(_))
        )
    )
}

/// All nine digits of a Time64(ns) or zoned Timestamp(ns) cell, spelled as DuckDB spells TIME / TIMESTAMPTZ in UTC; None for any other type.
fn ns_text(a: &dyn arrow::array::Array, r: usize) -> Option<String> {
    use arrow::array::AsArray;
    use arrow::datatypes::{DataType, Time64NanosecondType, TimeUnit, TimestampNanosecondType};
    {
        let matched = a.data_type();
        if let DataType::Time64(TimeUnit::Nanosecond) = matched {
            let v = a.as_primitive::<Time64NanosecondType>().value(r);
            let t = chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                u32::try_from(v / 1_000_000_000).unwrap(),
                u32::try_from(v % 1_000_000_000).unwrap(),
            )
            .expect("time of day");
            Some(t.format("%H:%M:%S%.9f").to_string())
        } else if let DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) = matched {
            let v = a.as_primitive::<TimestampNanosecondType>().value(r);
            Some(
                chrono::DateTime::from_timestamp_nanos(v)
                    .format("%Y-%m-%d %H:%M:%S%.9f+00")
                    .to_string(),
            )
        } else {
            None
        }
    }
}

#[test]
fn round_micros_rounds_the_server_tick_and_keeps_a_micro() {
    for (got, want) in [
        ("2026-01-15 13:45:30.1266667", "2026-01-15 13:45:30.126667"),
        ("2026-01-15 13:45:30.126667", "2026-01-15 13:45:30.126667"),
        ("2026-01-15 13:45:30.126666", "2026-01-15 13:45:30.126666"),
        (
            "2026-01-15 13:45:59.9999996+00",
            "2026-01-15 13:46:00.000000",
        ),
    ] {
        assert_eq!(round_micros(got), want);
    }
}

/// Write `[id, Time64(ns), Timestamp(ns, UTC)]` rows to one parquet part under `dir` with arrow-rs (rivet's writer).
fn write_ns_part(dir: &Path, rows: &[(i64, i64, i64)]) {
    use arrow::array::{Int64Array, Time64NanosecondArray, TimestampNanosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("c0", DataType::Time64(TimeUnit::Nanosecond), true),
        Field::new(
            "c1",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
    ]));
    let batch = arrow::record_batch::RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Time64NanosecondArray::from_iter_values(
                rows.iter().map(|r| r.1),
            )),
            Arc::new(
                TimestampNanosecondArray::from_iter_values(rows.iter().map(|r| r.2))
                    .with_timezone("UTC"),
            ),
        ],
    )
    .unwrap();
    let f = std::fs::File::create(dir.join("part-0.parquet")).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

#[test]
fn arrow_cells_keeps_all_nine_digits_of_the_types_duckdb_narrows() {
    // 13:45:30.123456789 and 2026-06-23 04:30:00.123456789 UTC, and their microsecond truncations.
    let (t, ts) = (49_530_123_456_789_i64, 1_782_189_000_123_456_789_i64);
    let (full, cut) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_ns_part(full.path(), &[(1, t, ts)]);
    write_ns_part(cut.path(), &[(1, t - t % 1_000, ts - ts % 1_000)]);
    let cols = ["c0".to_string(), "c1".to_string()];
    let (a, b) = (
        arrow_cells(full.path(), &cols, None),
        arrow_cells(cut.path(), &cols, None),
    );
    assert_eq!(
        a[&1],
        vec![
            Some("13:45:30.123456789".to_string()),
            Some("2026-06-23 04:30:00.123456789+00".to_string())
        ]
    );
    let ts_canon = Some("timestamp".to_string());
    for k in 0..2 {
        assert_ne!(
            canon(&a[&1][k], &ts_canon),
            canon(&b[&1][k], &ts_canon),
            "c{k}: a truncated twin compares equal"
        );
    }
    let s = schema(full.path());
    assert!(duck_narrows(&s, "c0") && duck_narrows(&s, "c1") && !duck_narrows(&s, "id"));
    // Counted over the Arrow text, a sub-microsecond difference stays distinct.
    let mut two = Cells::new();
    two.insert(1, a[&1].clone());
    two.insert(2, vec![b[&1][0].clone(), b[&1][1].clone()]);
    assert_eq!(
        counts_of(&two, &[ts_canon.clone(), ts_canon]),
        vec![2, 2, 2, 2, 2]
    );
}

#[test]
fn arrow_overlay_grades_every_delivered_leg_on_arrow_text() {
    // DuckDB collapsed two ids that differ below the microsecond; Arrow keeps them apart.
    let duck = |v: &str| -> Cells {
        [
            (1, vec![Some(v.to_string())]),
            (2, vec![Some(v.to_string())]),
        ]
        .into()
    };
    let arrow: Cells = [
        (1, vec![Some("13:45:30.123456789".to_string())]),
        (2, vec![Some("13:45:30.123456".to_string())]),
    ]
    .into();
    let legs_named = [
        "batch",
        "batch_stream",
        "batch_snapshot",
        "stream",
        "snapshot",
        "final",
    ];
    let mut legs: BTreeMap<String, Cells> = legs_named
        .iter()
        .map(|l| (l.to_string(), duck("13:45:30.123456")))
        .collect();
    legs.insert("source".into(), arrow.clone());
    let mut counts: BTreeMap<String, Vec<i64>> =
        legs.keys().map(|l| (l.clone(), vec![2, 2, 1])).collect();
    let canons = [Some("timestamp".to_string())];
    arrow_overlay(&mut legs, &mut counts, 0, &canons, &arrow, &arrow, &arrow);
    for l in legs_named.iter().chain(&["source"]) {
        assert_eq!(legs[*l], arrow, "{l}");
        assert_eq!(counts[*l], vec![2, 2, 2], "{l}");
    }
}

#[test]
fn canon_interval_reads_both_renderings_alike() {
    for (iso, duck) in [
        ("P1Y2M3D", "1 year 2 months 3 days"),
        ("P1DT4H5M6.5S", "1 day 04:05:06.5"),
        ("PT-1H-2M", "-01:02:00"),
        ("PT0S", "00:00:00"),
    ] {
        assert_eq!(canon_interval(iso), canon_interval(duck), "{iso} vs {duck}");
    }
    assert_ne!(canon_interval("P1M"), canon_interval("1 day"));
    assert_eq!(
        canon_interval(r#"["P1D","PT2H",null]"#),
        canon_interval(r#"["1 day","02:00:00",null]"#)
    );
    assert_ne!(
        canon_interval(r#"["P1D"]"#),
        canon_interval(r#"["P1D","PT2H"]"#)
    );
    assert_ne!(
        canon_interval(r#"["P1D",null]"#),
        canon_interval(r#"["P1D"]"#)
    );
}

/// Column names `c0..` of the ledger rows.
fn columns(rows: &[Row]) -> Vec<String> {
    (0..rows.len()).map(|i| format!("c{i}")).collect()
}

/// Sample `i` of every row, `NULL` where a row has fewer samples.
fn values(rows: &[Row], i: usize) -> Vec<String> {
    rows.iter()
        .map(|r| r.sample.get(i).cloned().unwrap_or_else(|| "NULL".into()))
        .collect()
}

/// Rows 1..=n hold the samples, rows n+1..=2n start NULL; returns n.
fn seed(lg: &Ledger, st: &Stand<'_>) -> i64 {
    assert!(
        lg.rows.iter().all(|r| !r.refuses),
        "{}: split the batch-refused rows off first",
        st.engine
    );
    let (cols, t) = (columns(&lg.rows), &st.table);
    let n = i64::try_from(lg.rows.iter().map(|r| r.sample.len()).max().unwrap()).unwrap();
    for i in 0..usize::try_from(n).unwrap() {
        (st.exec)(&format!(
            "INSERT INTO {t} (id, {}) VALUES ({}, {})",
            cols.join(", "),
            i + 1,
            values(&lg.rows, i).join(", ")
        ));
    }
    for id in n + 1..=2 * n {
        (st.exec)(&format!("INSERT INTO {t} (id) VALUES ({id})"));
    }
    (st.settle)(2 * n);
    n
}

/// After the snapshot: one UPDATE per row rewrites every column (rows n+1..=2n take the samples, row 1 goes NULL), and rows 2n+1..=3n insert them again.
fn rewrite(lg: &Ledger, st: &Stand<'_>, n: i64) {
    let (cols, t) = (columns(&lg.rows), &st.table);
    let set = |vals: &[String]| -> String {
        cols.iter()
            .zip(vals)
            .map(|(c, v)| format!("{c} = {v}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    for i in 0..usize::try_from(n).unwrap() {
        (st.exec)(&format!(
            "UPDATE {t} SET {} WHERE id = {}",
            set(&values(&lg.rows, i)),
            n + 1 + i64::try_from(i).unwrap()
        ));
    }
    let nulls = vec!["NULL".to_string(); cols.len()];
    (st.exec)(&format!("UPDATE {t} SET {} WHERE id = 1", set(&nulls)));
    for i in 0..usize::try_from(n).unwrap() {
        (st.exec)(&format!(
            "INSERT INTO {t} (id, {}) VALUES ({}, {})",
            cols.join(", "),
            2 * n + 1 + i64::try_from(i).unwrap(),
            values(&lg.rows, i).join(", ")
        ));
    }
    (st.settle)(2 * n + 2 * (n + 1) + n);
}

/// The DuckDB projection of every row: the same text for every stage DuckDB reads.
fn projection(rows: &[Row]) -> String {
    rows.iter()
        .zip(columns(rows))
        .map(|(r, c)| match r.render.duck.as_deref() {
            Some(ARROW) => format!("CAST(NULL AS VARCHAR) AS {c}"),
            d => format!(
                "CAST({} AS VARCHAR) AS {c}",
                d.unwrap_or("{c}").replace("{c}", &c)
            ),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The attached source `from`, with every `render.server` column replaced by the server's own rendering read through `pass`.
fn server_rendered(rows: &[Row], from: &str, pass: &str, bare: &str) -> String {
    let server: Vec<(String, &str)> = rows
        .iter()
        .zip(columns(rows))
        .filter_map(|(r, c)| r.render.server.as_deref().map(|e| (c, e)))
        .collect();
    if server.is_empty() {
        return from.to_string();
    }
    let sql = format!(
        "SELECT id, {} FROM {bare}",
        server
            .iter()
            .map(|(c, e)| format!("{} AS {c}", e.replace("{c}", c)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    format!(
        "(SELECT t.* REPLACE ({}) FROM {from} t JOIN {} p ON p.id = t.id)",
        server
            .iter()
            .map(|(c, _)| format!("p.{c} AS {c}"))
            .collect::<Vec<_>>()
            .join(", "),
        pass.replace("{sql}", &sql.replace('\'', "''"))
    )
}

/// ATTACH the state backend a `census_oracle()` rig ran against as `alias`: Postgres when the gate grades one, else the SQLite file beside its config.
fn state_attach(rig: &Rig, alias: &str) -> String {
    let state = state_url_under_test().unwrap_or_else(|| {
        format!(
            "{}/.rivet_state.db",
            rig.oracle_container_out().trim_end_matches("/out")
        )
    });
    state_attach_sql(&state, alias)
}

/// `COUNT(*)`, then `COUNT(col)` and `COUNT(DISTINCT col)` per column, over `leg`'s rows.
fn counts_of(rows: &Cells, canons: &[Option<String>]) -> Vec<i64> {
    let mut out = vec![i64::try_from(rows.len()).unwrap()];
    for (k, how) in canons.iter().enumerate() {
        let vals: Vec<String> = rows.values().filter_map(|r| canon(&r[k], how)).collect();
        let distinct: std::collections::BTreeSet<&String> = vals.iter().collect();
        out.push(i64::try_from(vals.len()).unwrap());
        out.push(i64::try_from(distinct.len()).unwrap());
    }
    out
}

/// Column `k` of every delivered leg replaced by Arrow's cells (DuckDB narrowed them), and every leg's (non-null, distinct) for `k` recounted over that text.
fn arrow_overlay(
    legs: &mut BTreeMap<String, Cells>,
    counts: &mut BTreeMap<String, Vec<i64>>,
    k: usize,
    canons: &[Option<String>],
    a_b: &Cells,
    a_s: &Cells,
    a_snap: &Cells,
) {
    for (leg, rows) in legs.iter_mut() {
        let from: &[&Cells] = match leg.as_str() {
            "batch" | "batch_stream" | "batch_snapshot" => &[a_b],
            "stream" => &[a_s],
            "snapshot" => &[a_snap],
            // The final image is the last streamed row of an id, else its snapshot row.
            "final" => &[a_s, a_snap],
            _ => &[],
        };
        if !from.is_empty() {
            for (id, row) in rows.iter_mut() {
                row[k] = from
                    .iter()
                    .find_map(|a| a.get(id))
                    .unwrap_or_else(|| panic!("{leg} id {id}: no Arrow row"))[k]
                    .clone();
            }
        }
        let n = counts_of(rows, canons);
        let c = counts
            .get_mut(leg)
            .unwrap_or_else(|| panic!("no counts for {leg}"));
        c[1 + 2 * k] = n[1 + 2 * k];
        c[2 + 2 * k] = n[2 + 2 * k];
    }
}

/// (leg, sample literal, id, canonical value, canonical source value).
type Graded = (&'static str, String, i64, Option<String>, Option<String>);

/// What one column showed across the stages, as `grade_column` grades it.
#[derive(Default)]
struct Seen {
    /// (stage, delivered type) per stage that carries a Parquet schema.
    types: Vec<(&'static str, String)>,
    /// Every leg graded against the source.
    values: Vec<Graded>,
    /// The ClickHouse column type, when a warehouse leg ran.
    clickhouse: Option<Option<String>>,
}

/// The ledger verdict on one column: wrong types and values, excused only by the class a marker declares, and every marker or defect sample that no longer fires.
fn grade_column(what: &str, r: &Row, seen: &Seen) -> Vec<String> {
    let mut bad = Vec::new();
    let ch_ran = seen.clickhouse.is_some();
    let (kd, chd) = (
        r.known_defect.is_some(),
        r.clickhouse_defect.is_some() && ch_ran,
    );
    let (mut kd_hits, mut ch_hits) = (0usize, 0usize);
    let mut hit_samples: std::collections::BTreeSet<(bool, &str)> = Default::default();
    for (mode, got) in &seen.types {
        let want = &r.delivery;
        if got == want {
            continue;
        }
        if kd && Some(got) == r.today_delivery.as_ref() {
            kd_hits += 1;
        } else {
            bad.push(format!(
                "{what}: {mode} delivers `{got}`, the ledger says `{want}` (today {:?})",
                r.today_delivery
            ));
        }
    }
    for (leg, lit, id, got, src) in &seen.values {
        if got == src {
            continue;
        }
        if r.defect_samples.contains(lit) {
            kd_hits += 1;
            hit_samples.insert((false, lit));
        } else if leg.starts_with("ClickHouse") && r.clickhouse_defect_samples.contains(lit) {
            ch_hits += 1;
            hit_samples.insert((true, lit));
        } else {
            bad.push(format!("{what} id {id}: {leg} {got:?}, source {src:?}"));
        }
    }
    if let Some(got) = &seen.clickhouse
        && *got != r.clickhouse
    {
        let today = *got == r.today_clickhouse;
        if kd && today {
            kd_hits += 1;
        } else if chd && today {
            ch_hits += 1;
        } else {
            bad.push(format!(
                "{what}: ClickHouse holds `{got:?}`, the ledger says `{:?}` (today {:?})",
                r.clickhouse, r.today_clickhouse
            ));
        }
    }
    if kd && kd_hits == 0 {
        bad.push(format!(
            "{what}: known_defect row now passes — remove the marker"
        ));
    }
    if chd && ch_hits == 0 {
        bad.push(format!(
            "{what}: clickhouse_defect row now passes in ClickHouse — remove the marker"
        ));
    }
    for (ch, list) in [
        (false, &r.defect_samples),
        (true, &r.clickhouse_defect_samples),
    ] {
        for s in list.iter().filter(|_| !ch || ch_ran) {
            if !hit_samples.contains(&(ch, s.as_str())) {
                bad.push(format!(
                    "{what}: defect sample `{s}` now matches the source — drop it from the ledger"
                ));
            }
        }
    }
    bad
}

/// A ledger row with only the fields `grade_column` reads.
fn graded_row(delivery: &str) -> Row {
    Row {
        native: "T".into(),
        sample: Vec::new(),
        delivery: delivery.into(),
        render: Render::default(),
        known_defect: None,
        today_delivery: None,
        today_clickhouse: None,
        defect_samples: Vec::new(),
        clickhouse: None,
        clickhouse_defect: None,
        clickhouse_defect_samples: Vec::new(),
        refuses: false,
    }
}

#[test]
fn the_state_backend_is_attached_where_the_duckdb_container_reaches_it() {
    let pg = state_attach_sql(
        "postgresql://rivet:rivet@127.0.0.1:5433/postgres?options=-csearch_path%3Dx",
        "bst",
    );
    assert!(
        pg.contains("@postgres-state:5432/postgres?options=-csearch_path%3Dx")
            && pg.contains("AS bst (TYPE postgres, READ_ONLY)")
            && !pg.contains("127.0.0.1"),
        "{pg}"
    );
    let lite = state_attach_sql("/work/t/.rivet_state.db", "cst");
    assert!(
        lite.contains("ATTACH '/work/t/.rivet_state.db' AS cst (TYPE sqlite, READ_ONLY)"),
        "{lite}"
    );
}

#[test]
fn grade_column_excuses_only_the_declared_defect_class_and_flags_stale_markers() {
    let s = |v: &str| Some(v.to_string());
    let value = |leg: &'static str, lit: &str, got: &str, src: &str| {
        (leg, lit.to_string(), 1, s(got), s(src))
    };
    let kd = Row {
        known_defect: s("ADR-0038 step"),
        today_delivery: s("Boolean"),
        defect_samples: vec!["5".into(), "-1".into()],
        ..graded_row("Int8")
    };
    let chd = Row {
        clickhouse: s("Array(Nullable(String))"),
        today_clickhouse: s("Array(Nullable(String))"),
        clickhouse_defect: s("ADR-0038 step"),
        clickhouse_defect_samples: vec!["NULL".into()],
        ..graded_row("List(Utf8)")
    };
    let today = vec![("batch", "Boolean".to_string())];
    let cases: Vec<(&str, &Row, Seen, Vec<&str>)> = vec![
        (
            "an excused sample",
            &kd,
            Seen {
                types: today.clone(),
                values: vec![
                    value("batch", "5", "1", "5"),
                    value("batch", "-1", "1", "-1"),
                ],
                ..Seen::default()
            },
            vec![],
        ),
        (
            "an unexcused mismatch on a known_defect row",
            &kd,
            Seen {
                types: today.clone(),
                values: vec![
                    value("batch", "5", "1", "5"),
                    value("batch", "-1", "1", "-1"),
                    value("CDC final image", "'x'", "y", "x"),
                ],
                ..Seen::default()
            },
            vec!["c0 T id 1: CDC final image Some(\"y\"), source Some(\"x\")"],
        ),
        (
            "a clickhouse_defect sample on the batch leg",
            &chd,
            Seen {
                values: vec![
                    value("batch", "NULL", "[]", "NULL"),
                    value("ClickHouse", "NULL", "[]", "NULL"),
                ],
                clickhouse: Some(s("Array(Nullable(String))")),
                ..Seen::default()
            },
            vec!["c0 T id 1: batch Some(\"[]\"), source Some(\"NULL\")"],
        ),
        (
            "a ClickHouse marker on a run that loaded nothing is not stale",
            &chd,
            Seen::default(),
            vec![],
        ),
        (
            "a stale marker",
            &kd,
            Seen {
                types: vec![("batch", "Int8".to_string())],
                ..Seen::default()
            },
            vec![
                "c0 T: known_defect row now passes — remove the marker",
                "c0 T: defect sample `5` now matches the source — drop it from the ledger",
                "c0 T: defect sample `-1` now matches the source — drop it from the ledger",
            ],
        ),
        (
            "a stale sample",
            &kd,
            Seen {
                types: today.clone(),
                values: vec![value("batch", "5", "1", "5")],
                ..Seen::default()
            },
            vec!["c0 T: defect sample `-1` now matches the source — drop it from the ledger"],
        ),
        (
            "a delivery that is neither the target nor today's",
            &kd,
            Seen {
                types: vec![
                    ("batch", "Boolean".to_string()),
                    ("cdc stream", "Utf8".to_string()),
                ],
                values: vec![
                    value("batch", "5", "1", "5"),
                    value("batch", "-1", "1", "-1"),
                ],
                ..Seen::default()
            },
            vec![
                "c0 T: cdc stream delivers `Utf8`, the ledger says `Int8` (today Some(\"Boolean\"))",
            ],
        ),
        (
            "a ClickHouse type that is neither the target nor today's",
            &chd,
            Seen {
                values: vec![value("ClickHouse", "NULL", "[]", "NULL")],
                clickhouse: Some(s("Nullable(String)")),
                ..Seen::default()
            },
            vec![
                "c0 T: ClickHouse holds `Some(\"Nullable(String)\")`, the ledger says \
                 `Some(\"Array(Nullable(String))\")` (today Some(\"Array(Nullable(String))\"))",
            ],
        ),
    ];
    for (name, row, seen, want) in cases {
        assert_eq!(grade_column("c0 T", row, &seen), want, "{name}");
    }
    let samples = [
        ("number", "1.50E2"),
        ("timestamp", "2024-01-01 00:00:00.500000+00"),
        ("float32", "1.5"),
        ("float64", "2.25"),
        ("interval", "P1Y2M3DT4H5M6.5S"),
        ("round_micros", "2026-01-15 13:45:30.1266667"),
        ("tagged_number", "\u{1f}1E+2"),
    ];
    assert_eq!(
        samples.map(|(c, _)| c),
        CANONS,
        "a canon without a sample here"
    );
    for (how, v) in samples {
        assert!(canon(&s(v), &s(how)).is_some(), "{how}");
    }
    let tagged = |v: &str| canon(&s(v), &s("tagged_number"));
    assert_ne!(
        tagged("007"),
        tagged("7"),
        "a varchar variant compares as its exact text"
    );
    assert_ne!(
        tagged("1e2"),
        tagged("100"),
        "a varchar variant compares as its exact text"
    );
    assert_eq!(
        tagged("\u{1f}1E+2"),
        tagged("100"),
        "a float variant compares by value"
    );
    assert_eq!(
        tagged("\u{1f}1E-07"),
        tagged("0.0000001"),
        "a float variant compares by value"
    );
}

/// Every stage of one engine, read by one DuckDB session (the source by its client when DuckDB cannot attach it), against the ledger and each other; returns every violation.
fn duckdb_ledger_verdict(lg: &Ledger, st: &Stand<'_>, n: i64) -> Vec<String> {
    let cols = columns(&lg.rows);
    let canons: Vec<Option<String>> = lg.rows.iter().map(|r| r.render.canon.clone()).collect();
    let (bdir, cdir) = (st.batch.out_dir(), st.cdc.out_dir());
    let (bc, cc) = (
        st.batch.oracle_container_out(),
        st.cdc.oracle_container_out(),
    );
    let (bs, cs, ss) = (schema(&bdir), schema(&cdir), schema(&cdir.join("snapshot")));
    let proj = projection(&lg.rows);
    let mut setup = format!(
        "{} {} \
         CREATE TEMP VIEW fin AS SELECT * EXCLUDE (rn) FROM (SELECT *, row_number() OVER \
           (PARTITION BY id ORDER BY __pos IS NULL, __seq DESC) AS rn FROM read_parquet(\
           ['{cc}/snapshot/*.parquet', '{cc}/*.parquet'], union_by_name = true)) \
           WHERE rn = 1 AND coalesce(__op, '') <> 'delete'; \
         CREATE TEMP VIEW legs AS \
           SELECT 'batch' AS leg, CAST(id AS VARCHAR) AS id, {proj} FROM read_parquet('{bc}/*.parquet') \
           UNION ALL SELECT 'snapshot', CAST(id AS VARCHAR), {proj} FROM read_parquet('{cc}/snapshot/*.parquet') \
           UNION ALL SELECT 'stream', CAST(id AS VARCHAR), {proj} FROM read_parquet('{cc}/*.parquet') \
             WHERE __op IN ('insert', 'update') \
           UNION ALL SELECT 'final', CAST(id AS VARCHAR), {proj} FROM fin \
           UNION ALL SELECT 'batch_stream', CAST(id AS VARCHAR), {proj} FROM read_parquet('{bc}/*.parquet') \
             WHERE id IN (SELECT id FROM read_parquet('{cc}/*.parquet') WHERE __op IN ('insert', 'update')) \
           UNION ALL SELECT 'batch_snapshot', CAST(id AS VARCHAR), {proj} FROM read_parquet('{bc}/*.parquet') \
             WHERE id BETWEEN {} AND {}",
        state_attach(&st.batch, "bst"),
        state_attach(&st.cdc, "cst"),
        n + 1,
        2 * n,
    );
    if let Source::Attach { engine, database } = &st.source {
        let (attach, from) = engine.source_sql(database, &st.bare);
        let from = server_rendered(&lg.rows, &from, engine.passthrough(), &st.bare);
        setup = format!(
            "{} {} {attach} {setup} UNION ALL SELECT 'source', CAST(id AS VARCHAR), {proj} FROM {from}",
            engine.load_sql(),
            engine.scanner_settings()
        );
    }
    // What `rivet load` put into ClickHouse is the CDC delivery.
    let wh_ns: Vec<_> = cols.iter().map(|c| ns_type(&cs, c)).collect();
    if let Some(w) = &st.warehouse {
        setup = format!(
            "INSTALL httpfs; LOAD httpfs; {setup} UNION ALL SELECT 'warehouse', CAST(id AS VARCHAR), {proj} FROM {}",
            warehouse_relation(&lg.rows, w, false, &wh_ns)
        );
        if lg.rows.iter().any(|r| naive_ts(&r.delivery)) {
            setup = format!(
                "{setup} UNION ALL SELECT 'warehouse_text', CAST(id AS VARCHAR), {proj} FROM {}",
                warehouse_relation(&lg.rows, w, true, &wh_ns)
            );
        }
    }
    let stats = cols
        .iter()
        .map(|c| format!("count({c}), count(DISTINCT {c})"))
        .collect::<Vec<_>>()
        .join(", ");
    let warehouse_types = st.warehouse.as_ref().map(|w| {
        (
            "ch_types",
            format!(
                "SELECT decode(name), decode(type) FROM {}",
                clickhouse_relation(&format!(
                    "SELECT name, type FROM system.columns WHERE database = '{}' AND table = '{}'",
                    w.db,
                    w.rel()
                ))
            ),
        )
    });
    let mut queries = vec![
        ("legs", "SELECT * FROM legs".to_string()),
        (
            "counts",
            format!("SELECT leg, count(*), {stats} FROM legs GROUP BY leg"),
        ),
        // One query per state table: DuckDB 1.5.5 reuses one result for identical
        // aggregate subplans over same-named tables in two attached sqlite DBs (a UNION
        // ALL of ungrouped aggregates, a pair of scalar subqueries; measured 2026-09-30).
        (
            "bst_metrics",
            "SELECT export_name, sum(total_rows) FROM bst.export_metrics GROUP BY 1".to_string(),
        ),
        (
            "cst_metrics",
            "SELECT export_name, sum(total_rows) FROM cst.export_metrics GROUP BY 1".to_string(),
        ),
        (
            "bst_files",
            "SELECT export_name, sum(row_count) FROM bst.file_log GROUP BY 1".to_string(),
        ),
        (
            "cst_files",
            "SELECT export_name, sum(row_count) FROM cst.file_log GROUP BY 1".to_string(),
        ),
        (
            "bst_runs",
            "SELECT export_name, status, count(*) FROM bst.run_status GROUP BY 1, 2".to_string(),
        ),
        (
            "cst_runs",
            "SELECT export_name, status, count(*) FROM cst.run_status GROUP BY 1, 2".to_string(),
        ),
        (
            "cst_snapshot",
            "SELECT export_name, table_name, count(*) FROM cst.cdc_snapshot \
             WHERE completed_at IS NOT NULL GROUP BY 1, 2"
                .to_string(),
        ),
        (
            "parts",
            format!(
                "SELECT 'batch', count(*) FROM read_parquet('{bc}/*.parquet') \
                 UNION ALL SELECT 'snapshot', count(*) FROM read_parquet('{cc}/snapshot/*.parquet') \
                 UNION ALL SELECT 'stream', count(*) FROM read_parquet('{cc}/*.parquet')"
            ),
        ),
    ];
    if let Source::Attach { engine, database } = &st.source {
        let (_, from) = engine.source_sql(database, &st.bare);
        queries.push(("source_types", format!("DESCRIBE SELECT * FROM {from}")));
        let arrow: Vec<&String> = lg
            .rows
            .iter()
            .zip(&cols)
            .filter(|(r, _)| r.render.duck.as_deref() == Some(ARROW))
            .map(|(_, c)| c)
            .collect();
        if !arrow.is_empty() {
            if let Some(w) = &st.warehouse {
                let narrowed: String = arrow
                    .iter()
                    .map(|c| format!(", toString({c}) AS {c}"))
                    .collect();
                let decoded: String = arrow.iter().map(|c| format!(", decode({c})")).collect();
                queries.push((
                    "arrow_warehouse",
                    format!(
                        "SELECT decode(i){decoded} FROM {}",
                        clickhouse_relation(&format!(
                            "SELECT toString(id) AS i{narrowed} FROM {}.{}{}",
                            w.db,
                            w.view,
                            Warehouse::live()
                        ))
                    ),
                ));
            }
            let casted: String = arrow
                .iter()
                .map(|c| format!(", CAST({c} AS VARCHAR)"))
                .collect();
            let texted: String = arrow
                .iter()
                .map(|c| format!(", {} AS {c}", engine.cast_text().replace("{c}", c)))
                .collect();
            queries.push((
                "arrow_source",
                format!(
                    "SELECT CAST(id AS VARCHAR){casted} FROM {}",
                    engine
                        .passthrough()
                        .replace("{sql}", &format!("SELECT id{texted} FROM {}", st.bare))
                ),
            ));
        }
    }
    queries.extend(warehouse_types);
    let out = duckdb_session_json(&setup, &queries);
    if std::env::var_os("LEDGER_DEBUG").is_some() {
        eprintln!("{}", serde_json::to_string_pretty(&out).unwrap());
    }

    let mut legs: BTreeMap<String, Cells> = BTreeMap::new();
    let mut by_leg: BTreeMap<String, Vec<Vec<Option<String>>>> = BTreeMap::new();
    for mut r in cells(&out["legs"]) {
        let leg = r.remove(0).expect("leg");
        by_leg.entry(leg).or_default().push(r);
    }
    for (leg, rows) in by_leg {
        legs.insert(leg, keyed(rows));
    }
    let mut counts: BTreeMap<String, Vec<i64>> = cells(&out["counts"])
        .into_iter()
        .map(|mut r| {
            let leg = r.remove(0).expect("leg");
            (
                leg,
                r.iter()
                    .map(|v| v.as_deref().unwrap().parse().unwrap())
                    .collect(),
            )
        })
        .collect();
    match &st.source {
        Source::Client { text_rows, render } => {
            let exprs = lg
                .rows
                .iter()
                .zip(&cols)
                .map(|(r, c)| {
                    r.render
                        .source
                        .as_deref()
                        .unwrap_or(render)
                        .replace("{c}", c)
                })
                .collect::<Vec<_>>()
                .join(", ");
            let id = render.replace("{c}", "id");
            let src = keyed(text_rows(&format!(
                "SELECT {id}, {exprs} FROM {}",
                st.table
            )));
            counts.insert("source".into(), counts_of(&src, &canons));
            legs.insert("source".into(), src);
        }
        Source::Attach { .. } => {
            for (r, c) in lg.rows.iter().zip(&cols) {
                assert!(
                    r.render.source.is_none(),
                    "{}: {c} names a client-side source render, but DuckDB reads this source",
                    st.engine
                );
            }
        }
    }
    let (a_b, a_s, a_snap) = (
        arrow_cells(&bdir, &cols, None),
        arrow_cells(&cdir, &cols, Some(&["update", "insert"])),
        arrow_cells(&cdir.join("snapshot"), &cols, None),
    );
    for (k, c) in cols.iter().enumerate() {
        if [&bs, &cs, &ss].iter().any(|s| duck_narrows(s, c)) {
            arrow_overlay(&mut legs, &mut counts, k, &canons, &a_b, &a_s, &a_snap);
        }
    }
    let arrow_source = keyed(out.get("arrow_source").map(cells).unwrap_or_default());
    let arrow_warehouse = keyed(out.get("arrow_warehouse").map(cells).unwrap_or_default());
    let ch_types: BTreeMap<String, String> = out
        .get("ch_types")
        .map(cells)
        .unwrap_or_default()
        .into_iter()
        .map(|r| (r[0].clone().unwrap(), r[1].clone().unwrap()))
        .collect();

    let all: Vec<i64> = (1..=3 * n).collect();
    let captured: Vec<i64> = std::iter::once(1).chain(n + 1..=3 * n).collect();
    let snapshot: Vec<i64> = (1..=2 * n).collect();
    let wh_text = legs.contains_key("warehouse_text");
    let mut bad = Vec::new();
    for (leg, want) in [
        ("source", &all),
        ("batch", &all),
        ("final", &all),
        ("stream", &captured),
        ("snapshot", &snapshot),
    ]
    .into_iter()
    .chain(st.warehouse.as_ref().map(|_| ("warehouse", &all)))
    .chain(wh_text.then_some(("warehouse_text", &all)))
    {
        let got: Vec<i64> = legs
            .get(leg)
            .map(|c| c.keys().copied().collect())
            .unwrap_or_default();
        if &got != want {
            bad.push(format!("{leg}: ids {got:?}, want {want:?}"));
        }
    }
    if !bad.is_empty() {
        return bad;
    }
    let v = |leg: &str, id: i64, k: usize| canon(&legs[leg][&id][k], &canons[k]);
    // The sample literal source id `id` holds: `NULL` for id 1 (the rewrite nulls it) and past a row's samples.
    let literal = |r: &Row, id: i64| -> String {
        (id != 1)
            .then(|| {
                r.sample
                    .get(usize::try_from((id - 1) % n).unwrap())
                    .cloned()
            })
            .flatten()
            .unwrap_or_else(|| "NULL".into())
    };
    // Snapshot id i holds what batch id `snap_twin(i)` holds (ids n+1..=2n were seeded NULL, like batch id 1).
    let snap_twin = |i: i64| if i <= n { n + i } else { 1 };
    let mut arrow_seen = 0;
    for (k, (col, r)) in cols.iter().zip(&lg.rows).enumerate() {
        let what = format!("{col} {}", r.native);
        let arrow_row = r.render.duck.as_deref() == Some(ARROW);
        let arrow_at = arrow_seen;
        arrow_seen += usize::from(arrow_row);
        let mut seen = Seen {
            types: [("batch", &bs), ("cdc stream", &cs), ("cdc snapshot", &ss)]
                .into_iter()
                .map(|(mode, sch)| (mode, delivered(sch, col)))
                .collect(),
            values: Vec::new(),
            clickhouse: st
                .warehouse
                .as_ref()
                .map(|_| ch_types.get(col.as_str()).cloned()),
        };
        for &id in &all {
            let src = if arrow_row {
                canon(&arrow_source[&id][arrow_at], &canons[k])
            } else {
                v("source", id, k)
            };
            let mut push = |leg: &'static str, got: Option<String>| {
                seen.values
                    .push((leg, literal(r, id), id, got, src.clone()))
            };
            if arrow_row {
                push("batch", canon(&a_b[&id][k], &canons[k]));
            } else {
                push("batch", v("batch", id, k));
                push("CDC final image", v("final", id, k));
            }
            if st.warehouse.is_some() {
                push(
                    "ClickHouse",
                    if arrow_row {
                        canon(&arrow_warehouse[&id][arrow_at], &canons[k])
                    } else {
                        v("warehouse", id, k)
                    },
                );
            }
            if wh_text && naive_ts(&r.delivery) {
                push(
                    "ClickHouse text (session_timezone Asia/Tokyo)",
                    v("warehouse_text", id, k),
                );
            }
        }
        bad.extend(grade_column(&what, r, &seen));
        for &id in &captured {
            if !arrow_row && v("stream", id, k) != v("batch", id, k) {
                bad.push(format!(
                    "{what} id {id} (duckdb): cdc {:?}, batch {:?}",
                    v("stream", id, k),
                    v("batch", id, k)
                ));
            }
            if a_s[&id][k] != a_b[&id][k] {
                bad.push(format!(
                    "{what} id {id} (arrow): cdc {:?}, batch {:?}",
                    a_s[&id][k], a_b[&id][k]
                ));
            }
        }
        for &i in &snapshot {
            let twin = snap_twin(i);
            if !arrow_row && v("snapshot", i, k) != v("batch", twin, k) {
                bad.push(format!(
                    "{what} snapshot id {i} (duckdb): {:?}, batch id {twin} {:?}",
                    v("snapshot", i, k),
                    v("batch", twin, k)
                ));
            }
            if a_snap[&i][k] != a_b[&twin][k] {
                bad.push(format!(
                    "{what} snapshot id {i} (arrow): {:?}, batch id {twin} {:?}",
                    a_snap[&i][k], a_b[&twin][k]
                ));
            }
        }
        if !arrow_row {
            let stat = |leg: &str| (counts[leg][1 + 2 * k], counts[leg][2 + 2 * k]);
            // A leg with named defect samples is graded against the source per id above.
            let (kd_values, ch_values) = (
                !r.defect_samples.is_empty(),
                !r.clickhouse_defect_samples.is_empty(),
            );
            for (leg, of, excused) in [
                ("batch", "source", kd_values),
                ("final", "source", kd_values),
                ("stream", "batch_stream", false),
                ("snapshot", "batch_snapshot", false),
                ("warehouse", "source", kd_values || ch_values),
            ] {
                if excused || leg == "warehouse" && st.warehouse.is_none() {
                    continue;
                }
                if stat(leg) != stat(of) {
                    bad.push(format!(
                        "{what}: {leg} has (non-null, distinct) {:?}, {of} {:?}",
                        stat(leg),
                        stat(of)
                    ));
                }
            }
        }
    }
    for (leg, of) in [
        ("batch", "source"),
        ("final", "source"),
        ("stream", "batch_stream"),
        ("warehouse", "source"),
    ] {
        if leg == "warehouse" && st.warehouse.is_none() {
            continue;
        }
        if counts[leg][0] != counts[of][0] {
            bad.push(format!(
                "{leg}: COUNT(*) {}, {of} {}",
                counts[leg][0], counts[of][0]
            ));
        }
    }
    if counts["snapshot"][0] != 2 * n {
        bad.push(format!(
            "snapshot: COUNT(*) {}, want {}",
            counts["snapshot"][0],
            2 * n
        ));
    }
    bad.extend(state_violations(&out, st, n));
    bad
}

/// The rows and runs rivet recorded in both state DBs against what DuckDB reads in the parts.
fn state_violations(out: &serde_json::Value, st: &Stand<'_>, n: i64) -> Vec<String> {
    let table = |q: &str| -> BTreeMap<String, i64> {
        cells(&out[q])
            .into_iter()
            .map(|mut r| {
                let v = r.pop().unwrap().map_or(0, |v| v.parse().unwrap());
                (
                    r.into_iter()
                        .map(Option::unwrap)
                        .collect::<Vec<_>>()
                        .join("/"),
                    v,
                )
            })
            .collect()
    };
    let parts: BTreeMap<String, i64> = table("parts");
    let (bname, cname) = (st.batch.export_name(), st.cdc.export_name());
    let captured = cells(&out["cst_snapshot"])
        .into_iter()
        .find(|r| r[0].as_deref() == Some(cname))
        .and_then(|r| r[1].clone())
        .unwrap_or_default();
    let snap = format!("{cname}__snapshot_{captured}");
    let got = |q: &str, key: &str| table(q).get(key).copied();
    let mut bad = Vec::new();
    for (what, recorded, want) in [
        ("batch parts", Some(parts["batch"]), 3 * n),
        ("batch export_metrics", got("bst_metrics", bname), 3 * n),
        ("batch file_log", got("bst_files", bname), 3 * n),
        (
            "batch successful runs",
            got("bst_runs", &format!("{bname}/success")),
            1,
        ),
        ("snapshot parts", Some(parts["snapshot"]), 2 * n),
        ("snapshot export_metrics", got("cst_metrics", &snap), 2 * n),
        ("snapshot file_log", got("cst_files", &snap), 2 * n),
        (
            "snapshot run",
            got("cst_runs", &format!("{snap}/success")),
            1,
        ),
        ("stream parts", Some(parts["stream"]), 2 * n + 1),
        (
            "stream export_metrics",
            got("cst_metrics", cname),
            2 * n + 1,
        ),
        ("stream file_log", got("cst_files", cname), 2 * n + 1),
        (
            "stream runs",
            got("cst_runs", &format!("{cname}/success")),
            2,
        ),
        (
            "completed cdc_snapshot row",
            got("cst_snapshot", &format!("{cname}/{captured}")),
            1,
        ),
    ] {
        if recorded != Some(want) {
            bad.push(format!(
                "state: {what} is {recorded:?}, DuckDB reads {want}"
            ));
        }
    }
    for q in ["bst_runs", "cst_runs"] {
        for (key, count) in table(q) {
            // A shared Postgres state backend holds other tests' runs too.
            let ours = key.starts_with(bname) || key.starts_with(cname);
            if ours && !key.ends_with("/success") {
                bad.push(format!("state: {q} holds {count} run(s) `{key}`"));
            }
        }
    }
    bad
}

/// Rows 1..=n of the batch-refused table hold the samples; returns n.
fn seed_refused(rows: &[Row], st: &Stand<'_>) -> usize {
    let cols = columns(rows);
    let n = rows.iter().map(|r| r.sample.len()).max().unwrap();
    for i in 0..n {
        let vals = values(rows, i);
        (st.exec)(&format!(
            "INSERT INTO {} (id, {}) VALUES ({}, {})",
            st.table,
            cols.join(", "),
            i + 1,
            vals.join(", ")
        ));
    }
    (st.settle)(i64::try_from(n).unwrap());
    n
}

/// Rows batch refuses today (known defects): batch must still refuse each by name, CDC deliver the target or its server text, and CDC values equal the source's own text; returns every violation.
fn duckdb_refused_verdict(
    rows: &[Row],
    st: &Stand<'_>,
    n: usize,
    batch_of: &dyn Fn(&str) -> Rig,
) -> Vec<String> {
    let cols = columns(rows);
    let cc = st.cdc.oracle_container_out();
    let cs = schema(&st.cdc.out_dir());
    let Source::Attach { engine, database } = &st.source else {
        panic!(
            "{}: batch-refused rows need a DuckDB-attached source",
            st.engine
        )
    };
    assert!(
        rows.iter().all(|r| r.known_defect.is_some()),
        "{}: batch-refused rows are known defects, graded against the server's own text",
        st.engine
    );
    let server_text = engine.server_text().unwrap_or_else(|| {
        panic!(
            "{}: batch-refused rows need the server's own text",
            st.engine
        )
    });
    let (attach, _) = engine.source_sql(database, &st.bare);
    let server_sql = format!(
        "SELECT id, {} FROM {}",
        cols.iter()
            .map(|c| format!("{} AS {c}", server_text.replace("{c}", c)))
            .collect::<Vec<_>>()
            .join(", "),
        st.bare
    );
    let from = engine
        .passthrough()
        .replace("{sql}", &server_sql.replace('\'', "''"));
    let proj = projection(rows);
    let stats = cols
        .iter()
        .map(|c| format!("count({c}), count(DISTINCT {c})"))
        .collect::<Vec<_>>()
        .join(", ");
    let setup = format!(
        "{} {} {attach} CREATE TEMP VIEW legs AS \
           SELECT 'source' AS leg, CAST(id AS VARCHAR) AS id, {proj} FROM {from} \
           UNION ALL SELECT 'stream', CAST(id AS VARCHAR), {proj} FROM read_parquet('{cc}/*.parquet') \
             WHERE __op = 'insert'",
        engine.load_sql(),
        engine.scanner_settings()
    );
    let out = duckdb_session_json(
        &setup,
        &[
            ("legs", "SELECT * FROM legs".to_string()),
            (
                "counts",
                format!("SELECT leg, count(*), {stats} FROM legs GROUP BY leg ORDER BY leg"),
            ),
        ],
    );
    let mut legs: BTreeMap<String, Vec<Vec<Option<String>>>> = BTreeMap::new();
    for mut r in cells(&out["legs"]) {
        let leg = r.remove(0).expect("leg");
        legs.entry(leg).or_default().push(r);
    }
    let (src, got) = (
        keyed(legs.remove("source").unwrap_or_default()),
        keyed(legs.remove("stream").unwrap_or_default()),
    );
    let mut bad = Vec::new();
    if got.len() != n || src.len() != n {
        bad.push(format!(
            "{} source rows and {} captured inserts, want {n} of each",
            src.len(),
            got.len()
        ));
        return bad;
    }
    // Rows ordered by leg: source, stream. A column DuckDB narrows takes Arrow's cells and is recounted over them.
    let mut counts = cells(&out["counts"]);
    let narrowed: Vec<usize> = (0..cols.len())
        .filter(|&k| duck_narrows(&cs, &cols[k]))
        .collect();
    let mut got = got;
    if !narrowed.is_empty() {
        let a = arrow_cells(&st.cdc.out_dir(), &cols, Some(&["insert"]));
        let canons: Vec<_> = rows.iter().map(|r| r.render.canon.clone()).collect();
        for (id, row) in &mut got {
            for &k in &narrowed {
                row[k] = a[id][k].clone();
            }
        }
        for (i, leg) in [&src, &got].into_iter().enumerate() {
            let n = counts_of(leg, &canons);
            for &k in &narrowed {
                counts[i][2 + 2 * k] = Some(n[1 + 2 * k].to_string());
                counts[i][3 + 2 * k] = Some(n[2 + 2 * k].to_string());
            }
        }
    }
    if counts[0][1..] != counts[1][1..] {
        bad.push(format!(
            "(COUNT(*), COUNT(col), COUNT(DISTINCT col)) per leg differ: {counts:?}"
        ));
    }
    for (k, (col, c)) in cols.iter().zip(rows).enumerate() {
        let what = format!("{col} {}", c.native);
        let run = batch_of(col).run_args(&[]);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        let by_name = said.contains(&format!("'{col}'")) || said.contains(&format!("• {col} ("));
        if run.status.success() || !by_name {
            bad.push(format!(
                "{what}: known_defect row now passes in batch (no refusal by name) — declare what it \
                 delivers and remove the marker:\n{said}"
            ));
        }
        let d = delivered(&cs, col);
        if d != c.delivery && Some(&d) != c.today_delivery.as_ref() {
            bad.push(format!(
                "{what}: cdc delivers `{d}`, neither the target `{}` nor today's {:?}",
                c.delivery, c.today_delivery
            ));
        }
        for (id, row) in &got {
            let (s, g) = (
                canon(&src[id][k], &c.render.canon),
                canon(&row[k], &c.render.canon),
            );
            if s != g {
                bad.push(format!(
                    "{what} id {id}: cdc renders {g:?}, the source {s:?}"
                ));
            }
        }
    }
    bad
}

/// The `CREATE TABLE` column list for the ledger rows after `id_ddl`.
fn columns_ddl(rows: &[Row], id_ddl: &str) -> String {
    std::iter::once(id_ddl.to_string())
        .chain(
            rows.iter()
                .enumerate()
                .map(|(i, r)| format!("c{i} {}", r.native)),
        )
        .collect::<Vec<_>>()
        .join(", ")
}

/// `rig` exporting under its own name, so a shared state backend keeps its rows apart from the CDC rig's on `table`.
fn batch_named(rig: Rig, table: &str) -> Rig {
    rig.export_named(&format!("{table}_batch"))
}

/// Put `rig`'s parts and state DB where DuckDB reads them.
fn graded(rig: Rig) -> Rig {
    rig.census_oracle()
}

/// The batch rig's four-way census (source, parts, metrics, file_log, manifests) must agree at `want` rows.
fn census_violations(rig: &Rig, want: i64) -> Vec<String> {
    let c = rig.row_census();
    if c.agrees() && c.source == want {
        Vec::new()
    } else {
        vec![format!("batch row census disagrees (want {want}): {c:?}")]
    }
}

/// Every type of the ledger is delivered by a change as the batch export and the source have it.
pub(crate) fn the_pg_ledger_streams_as_it_exports() {
    let ((_pg_cdc, _duckdb), (_clickhouse, _gcs)) =
        needs::<((PostgresCdc, DuckDb), (ClickHouse, FakeGcs))>();
    use postgres::NoTls;
    let (lg, refused) = split_refused(ledger("postgres"));
    let (loadable, lists) = split_lists(lg.clone());
    assert!(
        !lists.is_empty(),
        "the postgres ledger must hold list rows ClickHouse refuses a NULL of"
    );
    let connect =
        || postgres::Client::connect(postgres_cdc_url(), NoTls).expect("connect postgres");
    for s in &lg.setup {
        connect().batch_execute(s).unwrap();
    }
    let exec = |q: &str| {
        connect()
            .batch_execute(q)
            .unwrap_or_else(|e| panic!("{q}: {e}"))
    };
    let stand = |rows: &[Row], label: &str, snapshot: bool| {
        let table = unique_name(label);
        let slot = unique_name(&format!("{label}_slot"));
        exec(&format!(
            "CREATE TABLE {table} ({})",
            columns_ddl(rows, "id BIGINT PRIMARY KEY")
        ));
        let wslot = unique_name(&format!("{label}_ch_slot"));
        let guards = (
            PgTable::adopt_on(postgres_cdc_url(), table.clone()),
            Slot::new(slot.clone()),
            Slot::new(wslot.clone()),
        );
        let mut cdc = Rig::pg_cdc(&table, &slot);
        if snapshot {
            cdc = cdc.cdc_line("initial: snapshot");
        }
        let batch = batch_named(Rig::pg_batch(&table), &table).source_url(postgres_cdc_url());
        let wh = snapshot.then(|| warehouse(Rig::pg_cdc(&table, &wslot), &table));
        let st = Stand {
            engine: "postgres",
            bare: table.clone(),
            table,
            exec: &exec,
            source: Source::Attach {
                engine: OracleEngine::PostgresCdc,
                database: "rivet",
            },
            settle: &|_| {},
            cdc: graded(cdc),
            batch: graded(batch),
            warehouse: wh,
        };
        (st, guards)
    };
    let (mut st, _g) = stand(&lg.rows, "ledger_pg", true);
    let n = seed(&lg, &st);
    capture(&st);
    rewrite(&lg, &st, n);
    capture(&st);
    assert_null_list_refused(st.warehouse.as_ref().expect("warehouse leg"));
    st.warehouse = None;
    st.batch.run_ok();
    let mut bad = duckdb_ledger_verdict(&lg, &st, n);
    bad.extend(census_violations(&st.batch, 3 * n));
    assert!(
        bad.is_empty(),
        "{} ledger violations:\n{}",
        bad.len(),
        bad.join("\n")
    );

    let (st, _gl) = stand(&loadable.rows, "ledger_pg_ch", true);
    let n = seed(&loadable, &st);
    capture(&st);
    rewrite(&loadable, &st, n);
    capture(&st);
    load(&st);
    st.batch.run_ok();
    let mut bad = duckdb_ledger_verdict(&loadable, &st, n);
    bad.extend(census_violations(&st.batch, 3 * n));
    assert!(
        bad.is_empty(),
        "{} ledger violations (ClickHouse leg, rows without a list):\n{}",
        bad.len(),
        bad.join("\n")
    );

    for want in ["NUMERIC", "NUMERIC[]", "TSVECTOR"] {
        assert!(
            lg.rows.iter().any(|r| r.native == want),
            "the delivered side must grade `{want}`: {:?}",
            lg.rows.iter().map(|r| &r.native).collect::<Vec<_>>()
        );
    }
    if !refused.is_empty() {
        let (st, _g2) = stand(&refused, "ledger_pg_refused", false);
        st.cdc.run_ok();
        let n = seed_refused(&refused, &st);
        st.cdc.run_ok();
        let t = st.table.clone();
        let bad = duckdb_refused_verdict(&refused, &st, n, &|col| {
            Rig::pg_batch(&t)
                .export_named(&format!("{t}_{col}"))
                .source_url(postgres_cdc_url())
                .query(&format!("SELECT id, {col} FROM {t}"))
        });
        assert!(
            bad.is_empty(),
            "{} violations on batch-refused rows:\n{}",
            bad.len(),
            bad.join("\n")
        );
    }
}

/// Fails on any ledger violation in `bad` and on any the batch census of the `n` seeded rows adds.
fn assert_ledger_delivered(st: &Stand<'_>, n: i64, mut bad: Vec<String>) {
    bad.extend(census_violations(&st.batch, 3 * n));
    assert!(
        bad.is_empty(),
        "{} ledger violations:\n{}",
        bad.len(),
        bad.join("\n")
    );
}

/// Every type of the ledger is delivered by a change as the batch export and the source have it.
pub(crate) fn the_my_ledger_streams_as_it_exports() {
    let ((_mysql_cdc, _duckdb), (_clickhouse, _gcs)) =
        needs::<((MysqlCdc, DuckDb), (ClickHouse, FakeGcs))>();
    use mysql::prelude::Queryable;
    let lg = ledger("mysql");
    let table = unique_name("ledger_my");
    cdc_conn()
        .query_drop(format!(
            "CREATE TABLE {table} ({}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            columns_ddl(&lg.rows, "id BIGINT PRIMARY KEY")
        ))
        .unwrap();
    let _t = MysqlCdcTable(table.clone());
    let exec = |q: &str| {
        cdc_conn()
            .query_drop(q)
            .unwrap_or_else(|e| panic!("{q}: {e}"))
    };
    let cdc = Rig::mysql_cdc(&table).cdc_line("initial: snapshot");
    let batch = batch_named(Rig::mysql_batch(&table), &table).source_url(mysql_cdc_url());
    let st = Stand {
        engine: "mysql",
        bare: table.clone(),
        table: table.clone(),
        exec: &exec,
        source: Source::Attach {
            engine: OracleEngine::MysqlCdc,
            database: "rivet",
        },
        settle: &|_| {},
        cdc: graded(cdc),
        batch: graded(batch),
        warehouse: Some(warehouse(Rig::mysql_cdc(&table), &table)),
    };
    let n = seed(&lg, &st);
    capture(&st);
    rewrite(&lg, &st, n);
    capture(&st);
    load(&st);
    st.batch.run_ok();
    assert_ledger_delivered(&st, n, duckdb_ledger_verdict(&lg, &st, n));
}

/// Every type of the ledger is delivered by a change as the batch export and the source have it.
pub(crate) fn the_ms_ledger_streams_as_it_exports() {
    let ((_mssql_cdc, _duckdb), (_clickhouse, _gcs)) =
        needs::<((InTurn<MssqlCdc>, DuckDb), (ClickHouse, FakeGcs))>();
    let lg = ledger("mssql");
    let table = unique_name("ledger_ms");
    let ci = format!("dbo_{table}");
    mssql_cdc_exec(&format!(
        "CREATE TABLE dbo.{table} ({})",
        columns_ddl(&lg.rows, "id INT PRIMARY KEY")
    ));
    let _t = MssqlCdcTable {
        table: table.clone(),
        ci: ci.clone(),
    };
    enable_cdc(&table, &ci);
    let cdc = Rig::mssql_cdc(&table, &ci).cdc_line("initial: snapshot");
    let batch = batch_named(Rig::mssql_batch(&table), &table).source_url(mssql_cdc_url());
    let st = Stand {
        engine: "mssql",
        bare: table.clone(),
        table: format!("dbo.{table}"),
        exec: &mssql_cdc_exec,
        source: Source::Attach {
            engine: OracleEngine::MssqlCdc,
            database: "rivet",
        },
        settle: &|rows| wait_for_capture(&ci, rows),
        cdc: graded(cdc),
        batch: graded(batch),
        warehouse: Some(warehouse(Rig::mssql_cdc(&table, &ci), &table)),
    };
    let n = seed(&lg, &st);
    capture(&st);
    rewrite(&lg, &st, n);
    capture(&st);
    load(&st);
    st.batch.run_ok();
    assert_ledger_delivered(&st, n, duckdb_ledger_verdict(&lg, &st, n));
}

/// Every type of the ledger is delivered by a change as the batch export and the source have it.
#[cfg(feature = "oracle")]
pub(crate) fn the_ora_ledger_streams_as_it_exports() {
    let ((_oracle, _duckdb), (_clickhouse, _gcs)) =
        needs::<((InTurn<Oracle>, DuckDb), (ClickHouse, FakeGcs))>();
    const DECLARED: &str = "TIMESTAMP(9)";
    let mut lg = ledger("oracle");
    let declared_at = lg.rows.len();
    lg.rows.push(declared_timestamp_row("oracle", DECLARED));
    let t = crate::live_cdc_oracledb::cdc_table(
        "ledger_ora",
        &columns_ddl(&lg.rows, "id NUMBER(10) PRIMARY KEY"),
    );
    let declared = format!("columns: {{C{declared_at}: timestamp}}");
    assert_eq!(
        lg.rows.iter().filter(|r| r.native == DECLARED).count(),
        2,
        "the ledger's undeclared {DECLARED} text column and the declared one are both graded"
    );
    let cdc = Rig::oracle_cdc(t.name())
        .cdc_line("initial: snapshot")
        .export_line(&declared);
    let wh = warehouse_of(
        Rig::oracle_cdc(t.name()).export_line(&declared),
        &format!("RIVET_{}", t.name()),
        "ID",
    );
    let batch = batch_named(Rig::oracle_batch(t.name()), t.name()).export_line(&declared);
    let st = Stand {
        engine: "oracle",
        bare: t.name().to_string(),
        table: t.name().to_string(),
        exec: &ora_exec,
        source: Source::Client {
            text_rows: &ora_text_rows,
            render: "TO_CHAR({c})",
        },
        settle: &|_| {},
        cdc: graded(cdc),
        batch: graded(batch),
        warehouse: Some(wh),
    };
    let n = seed(&lg, &st);
    capture(&st);
    rewrite(&lg, &st, n);
    capture(&st);
    load(&st);
    st.batch.run_ok();
    let bad = duckdb_ledger_verdict(&lg, &st, n);
    assert!(
        bad.is_empty(),
        "{} ledger violations:\n{}",
        bad.len(),
        bad.join("\n")
    );
}

/// A decimal(38,38) is refused by the Snowflake resolver, whose scale tops at 37.
#[test]
#[ignore = "resolver-only, no stand"]
fn a_snowflake_decimal_with_scale_past_37_is_refused_by_the_resolver() {
    needs::<()>();
    use rivet_core::facade::types::target::{ExportTarget, TargetInput, TargetStatus};
    use rivet_core::facade::types::{RivetType, derive_fidelity};
    let rivet_type = RivetType::Decimal {
        precision: 38,
        scale: 38,
    };
    let spec = ExportTarget::Snowflake.resolve_column(TargetInput {
        column_name: "c",
        rivet_type: &rivet_type,
        arrow_type: None,
        fidelity: derive_fidelity(&rivet_type),
        declared_json: false,
    });
    assert!(
        spec.status == TargetStatus::Fail,
        "snowflake resolver: decimal(38,38) is built as {}, scale tops at 37",
        spec.target_type
    );
}

/// A change delivers every value of every type as a batch export of the row does.
fn a_change_delivers_the_values_of_a_batch(kind: SourceType) {
    match kind {
        SourceType::Postgres => the_pg_ledger_streams_as_it_exports(),
        SourceType::Mysql => the_my_ledger_streams_as_it_exports(),
        SourceType::Mssql => the_ms_ledger_streams_as_it_exports(),
        #[cfg(feature = "oracle")]
        SourceType::Oracle => the_ora_ledger_streams_as_it_exports(),
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => unreachable!("this build has no Oracle source"),
        SourceType::Mongo => {
            let (changed, exported) =
                crate::live_cdc_mongo::every_bson_type_streams_as_it_exports();
            assert_eq!(
                changed, exported,
                "a change and the export of one document differ"
            );
        }
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_cdc_delivers_values_as_batch_does() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_change_delivers_the_values_of_a_batch(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_cdc_delivers_values_as_batch_does() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_change_delivers_the_values_of_a_batch(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_delivers_values_as_batch_does() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_change_delivers_the_values_of_a_batch(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_cdc_delivers_values_as_batch_does() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_change_delivers_the_values_of_a_batch(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_cdc_delivers_values_as_batch_does() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_change_delivers_the_values_of_a_batch(SourceType::Mongo)
}

// @generated end
