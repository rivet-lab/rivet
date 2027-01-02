//! A type that is created, moved, renamed or dropped beside a running stream, read from a live server.

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeStream, DrainMode, Next, PriorRun};
    use crate::source::postgres::cdc::PgChangeStream;
    use crate::source::postgres::cdc::cell::map_pg_value;
    use crate::source::postgres::cdc::decode::parse_test_decoding;
    use crate::source::postgres::cdc::test_support::{CONN, text_list};
    use crate::source::postgres::cdc::types::{Domains, ReachedType, TypeKnowledge, absorb_types};
    use postgres::{Client, NoTls};

    const SESSION_OPEN_TUPLE_CEILING: i64 = 600;

    const TAKEN_SESSION_OPEN_TUPLE_CEILING: i64 = 600;

    const UNCAPTURED_SESSION_OPEN_TUPLE_CEILING: i64 = 1500;

    const LABEL_LOOKUP_TRANSACTION_CEILING: i64 = 60;

    /// Create a `test_decoding` slot in the database at `conn`, so the open reads it with the text parser.
    fn text_slot(conn: &str, slot: &str) {
        Client::connect(conn, NoTls)
            .unwrap()
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding')",
                &[&slot],
            )
            .unwrap();
    }

    /// One scratch database with `setup_statements` applied: the catalog tuples one session open over `public.t` reads, counted once every other backend has exited and flushed its statistics; the least of three opens, since a neighbour's DDL makes a session re-read its catalog and can only add; one measurement at a time on the server.
    fn session_open_catalog_tuples(
        tag: &str,
        setup_statements: &[String],
        configured: &[String],
    ) -> i64 {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        admin
            .batch_execute(
                "SELECT pg_advisory_lock(hashtext('rivet_test_session_open_catalog_tuples'))",
            )
            .unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_scan_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut setup = Client::connect(&conn, NoTls).unwrap();
        setup
            .batch_execute("CREATE TABLE public.t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        for statement in setup_statements {
            setup.batch_execute(statement).unwrap();
        }
        drop(setup);
        let mut monitor = Client::connect(&conn, NoTls).unwrap();
        let type_catalog_tuples = |monitor: &mut Client| -> i64 {
            for _ in 0..100 {
                let backends: i64 = monitor
                    .query_one(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()",
                        &[],
                    )
                    .unwrap()
                    .get(0);
                if backends == 1 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            let mut last = -1;
            for _ in 0..40 {
                monitor
                    .batch_execute("SELECT pg_stat_clear_snapshot()")
                    .unwrap();
                let now: i64 = monitor
                .query_one(
                    "SELECT COALESCE(sum(seq_tup_read + idx_tup_fetch), 0)::bigint FROM pg_stat_sys_tables WHERE relname IN ('pg_type', 'pg_attribute')",
                    &[],
                )
                .unwrap()
                .get(0);
                if now == last {
                    return now;
                }
                last = now;
                std::thread::sleep(std::time::Duration::from_millis(400));
            }
            last
        };
        text_slot(&conn, &slot);
        let least = (0..3)
            .map(|_| {
                let before = type_catalog_tuples(&mut monitor);
                let open = PgChangeStream::open(
                    &conn,
                    &slot,
                    PriorRun::default(),
                    None,
                    crate::source::cdc::PeekBound::Sized(10),
                    DrainMode::Continuous,
                    configured,
                    None,
                    None,
                    None,
                );
                drop(open.unwrap());
                type_catalog_tuples(&mut monitor) - before
            })
            .min()
            .unwrap();
        drop(monitor);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        least
    }

    /// Live: a session whose captured table holds no array reads no array catalog; the catalog tuples one open reads stay under the cost of the array scan alone.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_session_over_a_table_without_arrays_does_not_scan_the_type_catalog() {
        let delta = session_open_catalog_tuples("plain", &[], &["public.t".to_string()]);
        eprintln!("session open read {delta} catalog tuples");
        assert!(
            delta < SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {SESSION_OPEN_TUPLE_CEILING}: it read the type catalog wholesale"
        );
    }

    /// Live: a session over a database holding a thousand tables it does not capture reads no more of the type catalog than one over a database holding none.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_session_open_does_not_read_the_types_of_uncaptured_tables() {
        let thousand: Vec<String> = (0..4)
        .map(|q| {
            format!(
                "DO $$ BEGIN FOR i IN {}..{} LOOP EXECUTE format('CREATE TABLE public.u%s (id int PRIMARY KEY, v text, a int[])', i); END LOOP; END $$",
                q * 250 + 1,
                (q + 1) * 250
            )
        })
        .collect();
        let delta = session_open_catalog_tuples("thousand", &thousand, &["public.t".to_string()]);
        eprintln!("session open over 1000 uncaptured tables read {delta} catalog tuples");
        assert!(
            delta < UNCAPTURED_SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {UNCAPTURED_SESSION_OPEN_TUPLE_CEILING}: its cost grows with the tables it does not capture"
        );
    }

    /// Live: a session that names no table, as the anchor's throwaway open is, reads no type of the thousand tables its database holds.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_session_naming_no_table_reads_no_types_at_its_open() {
        let thousand: Vec<String> = (0..4)
        .map(|q| {
            format!(
                "DO $$ BEGIN FOR i IN {}..{} LOOP EXECUTE format('CREATE TABLE public.u%s (id int PRIMARY KEY, v text, a int[])', i); END LOOP; END $$",
                q * 250 + 1,
                (q + 1) * 250
            )
        })
        .collect();
        let delta = session_open_catalog_tuples("anchor", &thousand, &[]);
        eprintln!("anchor open over 1000 tables read {delta} catalog tuples");
        assert!(
            delta < UNCAPTURED_SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {UNCAPTURED_SESSION_OPEN_TUPLE_CEILING}: a session that names no table read the types of every table"
        );
    }

    /// Live: a session whose database holds a user type bearing a built-in name still reads the type catalog once, not once per decision.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_user_type_bearing_a_built_in_name_does_not_raise_the_cost_of_a_session_open() {
        let delta = session_open_catalog_tuples(
            "taken",
            &["CREATE DOMAIN public.inet AS text".to_string()],
            &["public.t".to_string()],
        );
        eprintln!("session open with a built-in name taken read {delta} catalog tuples");
        assert!(
            delta < TAKEN_SESSION_OPEN_TUPLE_CEILING,
            "one session open read {delta} catalog tuples, over {TAKEN_SESSION_OPEN_TUPLE_CEILING}: it read the type catalog more than once"
        );
    }

    /// Live: arrays met after the open, a column added mid-run included, decode as the whole-catalog map decodes them, for a named table and for every table.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_arrays_met_after_open_decode_as_the_whole_catalog_map_does() {
        arrays_met_after_open_match_the_whole_map(&["public.pgd_arr".to_string()], "named");
        arrays_met_after_open_match_the_whole_map(&[], "every");
    }

    /// Live: DDL that lands between a row's write and its read leaves its array columns delivered as the whole-catalog map delivers them, except a column retyped to a list, whose old value is delivered as that list.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_ddl_before_the_read_leaves_array_decoding_as_the_whole_catalog_map_does() {
        for (tag, ddl) in [
            ("drop", "ALTER TABLE pgd_vf DROP COLUMN ip"),
            (
                "retype",
                "ALTER TABLE pgd_vf ALTER COLUMN ip TYPE text[] USING ip::text[]",
            ),
            ("rename", "ALTER TABLE pgd_vf RENAME TO pgd_vf2"),
            ("droptable", "DROP TABLE pgd_vf"),
        ] {
            ddl_before_the_read_matches_the_whole_map(tag, ddl);
        }
    }

    /// One scratch database: a row written, `ddl` run, then the stream reads; every cell is compared with the whole-catalog map and the array cell with the source literal.
    fn ddl_before_the_read_matches_the_whole_map(tag: &str, ddl: &str) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_ddl_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(
            "CREATE TABLE public.pgd_vf (id INT PRIMARY KEY, ip inet[], n int[], v text); \
         CREATE TABLE public.pgd_vf_other (id INT PRIMARY KEY, ip inet[])",
        )
        .unwrap();
        text_slot(&conn, &slot);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &[
                "public.pgd_vf".to_string(),
                "public.pgd_vf_other".to_string(),
            ],
            None,
            None,
            None,
        )
        .unwrap();
        let whole = whole_map(&mut c);
        c.batch_execute(&format!(
            "INSERT INTO pgd_vf VALUES (1, '{{10.0.0.1/32,::1}}', '{{1,2}}', 'x'); {ddl}; \
         INSERT INTO pgd_vf_other VALUES (2, '{{10.9.0.1}}')"
        ))
        .unwrap();
        let mut got = Vec::new();
        while let Some(ev) = stream.next().map(Next::change).transpose() {
            let ev = ev.unwrap();
            if ev.table.starts_with("pgd_vf") {
                got.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        let want = changes_under(&mut c, &slot, &["pgd_vf", "pgd_vf_other"], &whole);
        drop(stream);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(got.len(), 2, "{tag}: both inserts are delivered: {got:?}");
        let bytes = |s: &str| RivetValue::Bytes(s.as_bytes().to_vec());
        type Rows = [(Option<std::sync::Arc<[String]>>, Option<Vec<RivetValue>>)];
        fn ip_cell(rows: &mut Rows, row: usize) -> Option<&mut RivetValue> {
            let at = rows[row]
                .0
                .as_ref()
                .and_then(|n| n.iter().position(|n| n == "ip"))?;
            rows[row].1.as_mut().map(|a| &mut a[at])
        }
        let mut want = want;
        let kept_as_list = tag == "retype";
        if kept_as_list {
            let list = RivetValue::Array(vec![bytes("10.0.0.1/32"), bytes("::1/128")]);
            assert_eq!(
                ip_cell(&mut got, 0).cloned(),
                Some(list),
                "{tag}: the column now holds a list, so the value is one: {got:?}"
            );
            *ip_cell(&mut got, 0).unwrap() = RivetValue::Null;
            *ip_cell(&mut want, 0).unwrap() = RivetValue::Null;
        }
        assert_eq!(got, want, "{tag}");
        for (row, literal) in [(0, "{10.0.0.1,::1}"), (1, "{10.9.0.1}")] {
            if kept_as_list && row == 0 {
                continue;
            }
            assert_eq!(
                ip_cell(&mut got, row).cloned(),
                Some(bytes(literal)),
                "{tag}: row {row} carries the server's text of the array: {got:?}"
            );
        }
    }

    /// Live: a user type named like a built-in the catalog statements cast to, first on the search path, leaves the open and the read as they are.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_user_type_named_like_a_cast_target_leaves_the_open_and_the_read_unchanged() {
        for (tag, ddl) in [
            ("oid", "CREATE DOMAIN public.oid AS text"),
            ("bool", "CREATE TYPE public.bool AS ENUM ('a')"),
            ("text", "CREATE TYPE public.text AS ENUM ('a')"),
            (
                "regnamespace",
                "CREATE TYPE public.regnamespace AS ENUM ('a')",
            ),
        ] {
            a_shadowed_cast_target_leaves_the_open_and_the_read_unchanged(tag, ddl);
        }
    }

    /// One scratch database whose search path puts `public` first with `ddl` shadowing a cast target: the stream opens and delivers an inet[] row as the server's text.
    fn a_shadowed_cast_target_leaves_the_open_and_the_read_unchanged(tag: &str, ddl: &str) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_cast_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut setup = Client::connect(&conn, NoTls).unwrap();
        setup
            .batch_execute("CREATE TABLE public.pgd_cast (id INT PRIMARY KEY, ip inet[], v text)")
            .unwrap();
        setup
            .batch_execute(&format!(
                "{ddl}; ALTER DATABASE {db} SET search_path = public, pg_catalog"
            ))
            .unwrap();
        drop(setup);
        text_slot(&conn, &slot);
        let opened = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.pgd_cast".to_string()],
            None,
            None,
            None,
        );
        let mut c = Client::connect(&conn, NoTls).unwrap();
        let mut got = Vec::new();
        let outcome = match opened {
            Ok(mut stream) => {
                c.batch_execute("INSERT INTO public.pgd_cast VALUES (1, '{10.0.0.1}', 'x')")
                    .unwrap();
                while let Some(ev) = stream.next().map(Next::change).transpose() {
                    match ev {
                        Ok(ev) => got.push((ev.image_names.clone(), ev.after.clone())),
                        Err(e) => panic!("{tag}: the read is refused: {e:#}"),
                    }
                }
                Ok(())
            }
            Err(e) => Err(format!("{e:#}")),
        };
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(outcome, Ok(()), "{tag}: the open is refused");
        assert_eq!(got.len(), 1, "{tag}: the insert is delivered: {got:?}");
        let (names, after) = &got[0];
        let at = names.as_ref().unwrap().iter().position(|n| n == "ip");
        assert_eq!(
            at.and_then(|i| after.as_ref().and_then(|a| a.get(i))),
            Some(&RivetValue::Bytes(b"{10.0.0.1}".to_vec())),
            "{tag}: the array cell is the server's text: {got:?}"
        );
    }

    /// One scratch database, one stream over `configured`, every array cell compared with the whole-catalog map's decoding.
    fn arrays_met_after_open_match_the_whole_map(configured: &[String], tag: &str) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_arr_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(
        "CREATE TYPE pgd_mood AS ENUM ('a', 'b'); CREATE DOMAIN pgd_nets AS inet[]; \
         CREATE DOMAIN pgd_dom AS int; CREATE DOMAIN \"PgdMix\" AS inet; \
         CREATE TABLE public.pgd_arr (id INT PRIMARY KEY, ip inet[], n int[], m pgd_mood[], d pgd_nets, t text[], mac macaddr[], p point[], ad pgd_dom[], \"Mx\" \"PgdMix\"[], \"Dm\" \"PgdMix\")",
    )
    .unwrap();
        text_slot(&conn, &slot);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            configured,
            None,
            None,
            None,
        )
        .unwrap();
        let whole = whole_map(&mut c);
        c.batch_execute(
        "INSERT INTO pgd_arr VALUES (1, '{10.0.0.1/32,::1}', '{1,2}', '{a,b}', '{192.168.0.0/16}', '{x,\"y z\"}', '{08:00:2b:01:02:03}', '{\"(1,2)\"}', '{7,8}', '{10.9.0.1}', '10.9.0.2'); \
         ALTER TABLE pgd_arr ADD COLUMN late cidr[]; \
         INSERT INTO pgd_arr (id, ip, late) VALUES (2, '{10.0.0.2}', '{10.1.0.0/16}')",
    )
    .unwrap();
        let mut got = Vec::new();
        while let Some(ev) = stream.next().map(Next::change).transpose() {
            let ev = ev.unwrap();
            if ev.table == "pgd_arr" {
                got.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        let want = changes_under(&mut c, &slot, &["pgd_arr"], &whole);
        drop(stream);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(got.len(), 2, "{tag}: both inserts are delivered");
        assert_eq!(got, want, "{tag}");
        assert_eq!(
            got[1].1.as_ref().and_then(|a| a.last()),
            Some(&RivetValue::Bytes(b"{10.1.0.0/16}".to_vec())),
            "{tag}: the column added mid-run carries the server's text: {got:?}"
        );
    }

    const COMP_TABLE: &str =
        "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int primary key, c comp[]);";

    const SEARCH_PATH_TYPES: &str = "CREATE SCHEMA s1; CREATE SCHEMA s2; CREATE TYPE s1.ct AS ENUM ('a','b'); \
     CREATE TYPE s2.ct AS (a int, b text); CREATE TABLE public.t (id int primary key, x s1.ct[], y s2.ct[]);";

    /// One scratch database: `setup`, a stream open, the open-time whole map, `after`, then every change read and compared with that map.
    fn scenario_matches_the_open_map(
        tag: &str,
        db_set: &str,
        setup: &str,
        after: &str,
        map_after_the_ddl: bool,
    ) -> (Vec<DecodedImage>, Vec<DecodedImage>) {
        scenario_read(tag, db_set, setup, after, map_after_the_ddl, false)
    }

    /// One scratch database as above, with the stream that reads opened again after `after` when `reopen` is set.
    fn scenario_read(
        tag: &str,
        db_set: &str,
        setup: &str,
        after: &str,
        map_after_the_ddl: bool,
        reopen: bool,
    ) -> (Vec<DecodedImage>, Vec<DecodedImage>) {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_sc_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        if !db_set.is_empty() {
            admin
                .batch_execute(&format!("ALTER DATABASE {db} SET {db_set}"))
                .unwrap();
        }
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(setup).unwrap();
        text_slot(&conn, &slot);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.t".to_string()],
            None,
            None,
            None,
        )
        .unwrap();
        let mut oracle = Client::connect(&conn, NoTls).unwrap();
        let mut whole = whole_map(&mut oracle);
        c.batch_execute(after).unwrap();
        if map_after_the_ddl {
            whole = whole_map(&mut oracle);
        }
        if reopen {
            drop(stream);
            stream = PgChangeStream::open(
                &conn,
                &slot,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(10_000),
                DrainMode::Continuous,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap();
        }
        let mut got = Vec::new();
        while let Some(ev) = stream.next().map(Next::change).transpose() {
            let ev = ev.unwrap();
            if ev.table == "t" {
                got.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        let want = changes_under(&mut oracle, &slot, &["t"], &whole);
        drop(stream);
        drop(oracle);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        (got, want)
    }

    /// Live: DDL on a type after the open, on its name, its schema or the search_path, leaves array decoding as the map the open builds decodes it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_ddl_on_a_type_after_the_open_leaves_array_decoding_as_the_open_map_does() {
        let scenarios: [(&str, &str, String, &str); 17] = [
        (
            "rename_composite",
            "",
            COMP_TABLE.to_string(),
            "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp RENAME TO comp2; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::comp2])",
        ),
        (
            "rename_then_recreate_as_enum",
            "",
            COMP_TABLE.to_string(),
            "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp RENAME TO comp_old; CREATE TYPE comp AS ENUM ('a','b'); ALTER TABLE t ADD COLUMN e comp[]; INSERT INTO t (id, e) VALUES (2, '{a,b}')",
        ),
        (
            "rename_range",
            "",
            "CREATE TYPE fr AS RANGE (subtype = float8); CREATE TABLE t (id int primary key, c fr[]);".to_string(),
            "INSERT INTO t VALUES (1, ARRAY[fr(1.5, 2.5)]); ALTER TYPE fr RENAME TO fr2; INSERT INTO t VALUES (2, ARRAY[fr(3.5, 4.5)])",
        ),
        (
            "rename_domain_of_an_element",
            "",
            "CREATE DOMAIN posint AS int CHECK (VALUE > 0); CREATE TABLE t (id int primary key, c posint[]);".to_string(),
            "INSERT INTO t VALUES (1, '{1,2}'); ALTER DOMAIN posint RENAME TO posint2; INSERT INTO t VALUES (2, '{3,4}')",
        ),
        (
            "rename_domain_over_an_array",
            "",
            "CREATE DOMAIN nets AS inet[]; CREATE TABLE t (id int primary key, d nets);".to_string(),
            "INSERT INTO t VALUES (1, '{10.0.0.1/32}'); ALTER DOMAIN nets RENAME TO nets2; INSERT INTO t VALUES (2, '{10.0.0.2/32}')",
        ),
        (
            "rename_row_type_of_a_table",
            "",
            "CREATE TABLE rt (x int, y text); CREATE TABLE t (id int primary key, c rt[]);".to_string(),
            "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::rt]); ALTER TABLE rt RENAME TO rt2; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::rt2])",
        ),
        (
            "rename_schema",
            "",
            "CREATE SCHEMA s; CREATE TYPE s.comp AS (a int); CREATE TABLE t (id int primary key, c s.comp[]);".to_string(),
            "INSERT INTO t VALUES (1, ARRAY[ROW(1)::s.comp]); ALTER SCHEMA s RENAME TO s9; INSERT INTO t VALUES (2, ARRAY[ROW(2)::s9.comp])",
        ),
        (
            "set_schema",
            "",
            format!("CREATE SCHEMA s2; {COMP_TABLE}"),
            "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp SET SCHEMA s2; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::s2.comp])",
        ),
        (
            "search_path_same_name_types",
            "search_path = s1, s2, public",
            SEARCH_PATH_TYPES.to_string(),
            "INSERT INTO public.t VALUES (1, '{a,b}', ARRAY[ROW(1,'q')::s2.ct])",
        ),
        (
            "search_path_same_name_types_renamed",
            "search_path = s1, s2, public",
            SEARCH_PATH_TYPES.to_string(),
            "INSERT INTO public.t VALUES (1, '{a,b}', ARRAY[ROW(1,'q')::s2.ct]); ALTER TYPE s1.ct RENAME TO ct_e; INSERT INTO public.t VALUES (2, '{b,a}', ARRAY[ROW(2,'r')::s2.ct])",
        ),
        (
            "drop_type_cascade",
            "",
            COMP_TABLE.to_string(),
            "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); DROP TYPE comp CASCADE; ALTER TABLE t ADD COLUMN v text; INSERT INTO t VALUES (2, 'z')",
        ),
        (
            "existing_domain_added_as_a_column",
            "",
            "CREATE DOMAIN dint AS int; CREATE DOMAIN dnets AS inet[]; CREATE TABLE t (id int primary key, v text);".to_string(),
            "ALTER TABLE t ADD COLUMN d dint, ADD COLUMN n dnets; INSERT INTO t VALUES (1, 'x', 7, '{10.0.0.1/32}')",
        ),
        (
            "enum_created_after_the_open",
            "",
            "CREATE TABLE t (id int primary key, v text);".to_string(),
            "CREATE TYPE mood AS ENUM ('a','b'); ALTER TABLE t ADD COLUMN m mood[]; INSERT INTO t VALUES (1, 'x', '{a,b}')",
        ),
        (
            "builtin_name_taken_before_the_open",
            "search_path = public, pg_catalog",
            "CREATE TYPE public.inet AS (a int); CREATE TABLE t (id int primary key, ip pg_catalog.inet[], q public.inet[]);".to_string(),
            "INSERT INTO t VALUES (1, '{10.0.0.1}', ARRAY[ROW(1)::public.inet])",
        ),
        (
            "builtin_name_taken_after_the_open",
            "search_path = public, pg_catalog",
            "CREATE TABLE t (id int primary key, ip pg_catalog.inet[]);".to_string(),
            "INSERT INTO t VALUES (1, '{10.0.0.1}'); CREATE TYPE public.inet AS (a int); INSERT INTO t VALUES (2, '{10.0.0.2}')",
        ),
        (
            "existing_composite_added_as_a_column",
            "",
            format!("{COMP_TABLE} CREATE TABLE u (id int primary key);"),
            "ALTER TABLE u ADD COLUMN c comp[]; INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TYPE comp RENAME TO comp3; INSERT INTO t VALUES (2, ARRAY[ROW(2,'y')::comp3])",
        ),
        (
            "information_schema_in_search_path",
            "search_path = public, information_schema",
            "CREATE TABLE t (id int primary key, c information_schema.cardinal_number[], s information_schema.sql_identifier[]);".to_string(),
            "INSERT INTO t VALUES (1, '{1,2}', '{a,b}')",
        ),
    ];
        let mut diverged = Vec::new();
        for (tag, db_set, setup, after) in &scenarios {
            let (got, want) = scenario_matches_the_open_map(tag, db_set, setup, after, false);
            if got.is_empty() || got != want {
                diverged.push(format!("{tag}:\n  stream {got:?}\n  main   {want:?}"));
            }
        }
        assert_eq!(
            diverged,
            Vec::<String>::new(),
            "scenarios of {} decode differently from the open-time whole map",
            scenarios.len()
        );
    }

    /// Live: a change written under a domain its column has since left decodes through that domain's base for a session opened after the retype, as the whole map decodes it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_change_written_under_a_domain_the_column_left_decodes_as_the_whole_map_does() {
        let scenarios = [
            ("dom_bytea", "bytea", "'\\x0102ff'", "'\\x03'"),
            ("dom_bool", "boolean", "true", "false"),
            (
                "dom_ts",
                "timestamp",
                "'2024-01-02 03:04:05.123456'",
                "'2025-01-01'",
            ),
            ("dom_date", "date", "'2024-01-02'", "'2025-01-01'"),
            (
                "dom_uuid",
                "uuid",
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
                "'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'",
            ),
            ("dom_int", "integer", "7", "8"),
        ];
        let mut diverged = Vec::new();
        for (tag, base, first, second) in scenarios {
            let setup = format!(
                "CREATE DOMAIN d_x AS {base}; CREATE TABLE t (id int primary key, v d_x); ALTER TABLE t REPLICA IDENTITY FULL;"
            );
            let after = format!(
                "INSERT INTO t VALUES (1, {first}); ALTER TABLE t ALTER COLUMN v TYPE {base}; INSERT INTO t VALUES (2, {second})"
            );
            let (got, want) = scenario_read(tag, "", &setup, &after, false, true);
            if got.len() != 2 || got != want {
                diverged.push(format!("{tag}:\n  stream {got:?}\n  main   {want:?}"));
            }
            if tag == "dom_bytea" {
                assert_eq!(
                    got[0].1.as_ref().and_then(|a| a.last()),
                    Some(&RivetValue::Bytes(vec![1, 2, 255])),
                    "{got:?}"
                );
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Move the slot's catalog horizon past every domain the setup made, which another session's open transaction or slot may hold back.
    fn settle_the_horizon(c: &mut Client, slot: &str) {
        for _ in 0..100 {
            let settled: bool = c
                .query_one(
                    "SELECT coalesce(bool_and(age(t.xmin) > age(s.catalog_xmin)), true) \
                   FROM pg_type t, pg_replication_slots s \
                  WHERE t.oid >= 16384 AND s.slot_name = $1::pg_catalog.text::pg_catalog.name",
                    &[&slot],
                )
                .unwrap()
                .get(0);
            if settled {
                return;
            }
            c.batch_execute("SELECT txid_current(); CHECKPOINT")
                .unwrap();
            c.batch_execute(&format!(
                "SELECT pg_replication_slot_advance('{slot}', pg_current_wal_lsn())"
            ))
            .unwrap();
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("fixture: the slot's catalog horizon never passed the domains");
    }

    /// One scratch database: `setup`, a stream open, `after`, then a second stream that reads every change of `t` since.
    fn events_after(tag: &str, db_set: &str, setup: &str, after: &str) -> Vec<ChangeEvent> {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_ev_{tag}"));
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        if !db_set.is_empty() {
            admin
                .batch_execute(&format!("ALTER DATABASE {db} SET {db_set}"))
                .unwrap();
        }
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(setup).unwrap();
        text_slot(&conn, &slot);
        let open = || {
            PgChangeStream::open(
                &conn,
                &slot,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(10_000),
                DrainMode::Continuous,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap()
        };
        drop(open());
        settle_the_horizon(&mut c, &slot);
        c.batch_execute(after).unwrap();
        let mut stream = open();
        let mut got = Vec::new();
        while let Some(ev) = stream.next().map(Next::change).transpose() {
            let ev = ev.unwrap();
            if ev.table == "t" {
                got.push(ev);
            }
        }
        drop(stream);
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        got
    }

    const RF: &str = "ALTER TABLE t REPLICA IDENTITY FULL";

    fn last_cell(ev: &ChangeEvent) -> RivetValue {
        ev.after.as_ref().and_then(|a| a.last()).cloned().unwrap()
    }

    /// Live: a value written under an array type its column has since left is read as the column holds it now: as the server converts it, a list when the column holds an array and the server's literal when it holds text.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_array_value_the_column_left_is_read_as_the_column_holds_it() {
        let scenarios: [(&str, String, &str, RivetValue); 12] = [
            (
                "dom_bytea_arr_to_bytea_arr",
                format!(
                    "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER TABLE t ALTER COLUMN b TYPE bytea[] USING b::bytea[]; INSERT INTO t VALUES (2, ARRAY['\\x03'::bytea])",
                RivetValue::Array(vec![RivetValue::Bytes(vec![1, 2, 255])]),
            ),
            (
                "dom_uuid_arr_to_uuid_arr",
                format!(
                    "CREATE DOMAIN d_u AS uuid; CREATE TABLE t (id int PRIMARY KEY, b d_u[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::d_u]); ALTER TABLE t ALTER COLUMN b TYPE uuid[] USING b::uuid[]; INSERT INTO t VALUES (2, ARRAY['b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'::uuid])",
                RivetValue::Array(vec![RivetValue::Bytes(vec![
                    0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd,
                    0x38, 0x0a, 0x11,
                ])]),
            ),
            (
                "inet_arr_to_text_arr",
                format!("CREATE TABLE t (id int PRIMARY KEY, b inet[]); {RF}"),
                "INSERT INTO t VALUES (1, '{10.0.0.1,::1}'); ALTER TABLE t ALTER COLUMN b TYPE text[] USING b::text[]; INSERT INTO t VALUES (2, '{x}')",
                text_list(&["10.0.0.1/32", "::1/128"]),
            ),
            (
                "comp_arr_to_text_arr",
                format!(
                    "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int PRIMARY KEY, b comp[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TABLE t ALTER COLUMN b TYPE text[] USING b::text[]; INSERT INTO t VALUES (2, '{z}')",
                text_list(&["(1,x)"]),
            ),
            (
                "inet_arr_to_text",
                format!("CREATE TABLE t (id int PRIMARY KEY, b inet[]); {RF}"),
                "INSERT INTO t VALUES (1, '{10.0.0.1,::1}'); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'x')",
                RivetValue::Bytes(b"{10.0.0.1,::1}".to_vec()),
            ),
            (
                "comp_arr_to_text",
                format!(
                    "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int PRIMARY KEY, b comp[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY[ROW(1,'x')::comp]); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'z')",
                RivetValue::Bytes(b"{\"(1,x)\"}".to_vec()),
            ),
            (
                "numrange_arr_to_text",
                format!("CREATE TABLE t (id int PRIMARY KEY, b numrange[]); {RF}"),
                "INSERT INTO t VALUES (1, ARRAY[numrange(1,2)]); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'x')",
                RivetValue::Bytes(b"{\"[1,2)\"}".to_vec()),
            ),
            (
                "dom_bytea_arr_to_text",
                format!(
                    "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; INSERT INTO t VALUES (2, 'x')",
                RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec()),
            ),
            (
                "inet_arr_to_cidr_arr",
                format!("CREATE TABLE t (id int PRIMARY KEY, b inet[]); {RF}"),
                "INSERT INTO t VALUES (1, '{10.0.0.1,::1}'); ALTER TABLE t ALTER COLUMN b TYPE cidr[] USING b::cidr[]; INSERT INTO t VALUES (2, '{10.0.0.0/8}')",
                RivetValue::Bytes(b"{10.0.0.1/32,::1/128}".to_vec()),
            ),
            (
                "macaddr_arr_to_macaddr8_arr",
                format!("CREATE TABLE t (id int PRIMARY KEY, b macaddr[]); {RF}"),
                "INSERT INTO t VALUES (1, '{08:00:2b:01:02:03}'); ALTER TABLE t ALTER COLUMN b TYPE macaddr8[] USING b::macaddr8[]; INSERT INTO t VALUES (2, '{08:00:2b:01:02:03:04:05}')",
                RivetValue::Bytes(b"{08:00:2b:ff:fe:01:02:03}".to_vec()),
            ),
            (
                "dom_arr_to_other_dom_arr",
                format!(
                    "CREATE DOMAIN d1 AS bytea; CREATE DOMAIN d2 AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d1[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d1]); ALTER TABLE t ALTER COLUMN b TYPE d2[] USING b::bytea[]::d2[]; INSERT INTO t VALUES (2, ARRAY['\\x03'::d2])",
                RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec()),
            ),
            (
                "dom_arr_to_text_dom_arr",
                format!(
                    "CREATE DOMAIN d1 AS bytea; CREATE DOMAIN dt AS text; CREATE TABLE t (id int PRIMARY KEY, b d1[]); {RF}"
                ),
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d1]); ALTER TABLE t ALTER COLUMN b TYPE dt[] USING b::text[]::dt[]; INSERT INTO t VALUES (2, ARRAY['q'::dt])",
                RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec()),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", &setup, after);
            let first = got.first().map(last_cell);
            if got.len() != 2
                || got.iter().any(|e| e.poison.is_some())
                || first.as_ref() != Some(&want)
            {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a value written under a type no catalog type bears now is read as its column's type when the column never changed, and is otherwise a refusal naming the column and the label, never the type's text read as another type's bytes; a NULL under it is delivered.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_under_a_type_the_catalog_no_longer_bears_is_refused_not_read_as_text() {
        let dom = format!(
            "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin); {RF}"
        );
        let arr = format!(
            "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin[]); {RF}"
        );
        let int_dom =
            format!("CREATE DOMAIN d_i AS int; CREATE TABLE t (id int PRIMARY KEY, b d_i); {RF}");
        let list = format!(
            "CREATE DOMAIN d_l AS text[]; CREATE TABLE t (id int PRIMARY KEY, b d_l); {RF}"
        );
        let scenarios: [(&str, &String, &str, Result<RivetValue, &str>); 7] = [
            (
                "list_renamed",
                &list,
                "INSERT INTO t VALUES (1, '{a,NULL}'); ALTER DOMAIN d_l RENAME TO d_l2; INSERT INTO t VALUES (2, '{b}')",
                Ok(RivetValue::Array(vec![
                    RivetValue::Bytes(b"a".to_vec()),
                    RivetValue::Null,
                ])),
            ),
            (
                "int_renamed",
                &int_dom,
                "INSERT INTO t VALUES (1, 7); ALTER DOMAIN d_i RENAME TO d_i2; INSERT INTO t VALUES (2, 8)",
                Ok(RivetValue::Int(7)),
            ),
            (
                "renamed",
                &dom,
                "INSERT INTO t VALUES (1, '\\x0102ff'); ALTER DOMAIN d_bin RENAME TO d_bin2; INSERT INTO t VALUES (2, '\\x03')",
                Ok(RivetValue::Bytes(vec![1, 2, 255])),
            ),
            (
                "moved",
                &dom,
                "CREATE SCHEMA s; INSERT INTO t VALUES (1, '\\x0102ff'); ALTER DOMAIN d_bin SET SCHEMA s; INSERT INTO t VALUES (2, '\\x03')",
                Ok(RivetValue::Bytes(vec![1, 2, 255])),
            ),
            (
                "dropped",
                &dom,
                "INSERT INTO t VALUES (1, '\\x0102ff'); ALTER TABLE t ALTER COLUMN b TYPE bytea; DROP DOMAIN d_bin; INSERT INTO t VALUES (2, '\\x03')",
                Err("b (type d_bin)"),
            ),
            (
                "array_dropped",
                &arr,
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER TABLE t ALTER COLUMN b TYPE bytea[] USING b::bytea[]; DROP DOMAIN d_bin; INSERT INTO t VALUES (2, ARRAY['\\x03'::bytea])",
                Err("b (type d_bin[])"),
            ),
            (
                "null",
                &dom,
                "INSERT INTO t VALUES (1, NULL); ALTER TABLE t ALTER COLUMN b TYPE bytea; DROP DOMAIN d_bin; INSERT INTO t VALUES (2, '\\x03')",
                Ok(RivetValue::Null),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", setup, after);
            let first = got.first().map(|e| (e.poison.clone(), last_cell(e)));
            let ok = got.len() == 2
                && match (&want, &first) {
                    (Err(want), Some((Some(why), _))) => {
                        why.contains(want) && why.contains("public.t")
                    }
                    (Ok(want), Some((None, cell))) => cell == want,
                    _ => false,
                };
            if !ok {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
            assert!(
                got[1].poison.is_none(),
                "{tag}: the row written after the change is delivered"
            );
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a value written under a domain name another domain now bears is read as its column's type when the column never changed, as the server's text under a text column and refused under any other, never read by the new domain; a real boolean column and a real bytea column are delivered as before.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_under_a_domain_name_another_domain_took_is_never_read_by_the_new_one() {
        let taken = |base: &str, value: &str, by: &str, retype: &str| -> (String, String) {
            (
                format!(
                    "CREATE DOMAIN d AS {base}; CREATE TABLE t (id int PRIMARY KEY, b d); {RF}"
                ),
                format!(
                    "INSERT INTO t VALUES (1, {value}); {retype}; ALTER DOMAIN d RENAME TO d_old; CREATE DOMAIN d AS {by}"
                ),
            )
        };
        let to_text = "ALTER TABLE t ALTER COLUMN b TYPE text";
        let date_as_time = || map_pg_value("date", "2024-01-02", true);
        let retyped = |base: &str, value: &str, to: &str| {
            let (setup, _) = taken(base, value, "", "");
            (
                setup,
                format!(
                    "INSERT INTO t VALUES (1, {value}); ALTER TABLE t ALTER COLUMN b TYPE {to}"
                ),
            )
        };
        let bytes = r"'\x0102ff'";
        let rename = "ALTER TABLE t RENAME COLUMN b TO c";
        let gone = |base: &str, value: &str, by: &str| taken(base, value, by, rename);
        let by_enum = |base: &str, value: &str| {
            let (setup, after) = taken(base, value, "", "");
            (
                setup,
                after.replace("CREATE DOMAIN d AS ", "CREATE TYPE d AS ENUM ('x')"),
            )
        };
        let listed = |base: &str, value: &str, by: &str| {
            let retype = format!("ALTER TABLE t ALTER COLUMN b TYPE {base}[]");
            let (setup, after) = taken(base, value, by, &retype);
            (setup.replace("b d)", "b d[])"), after)
        };
        let text = |t: &str| Some(RivetValue::Bytes(t.as_bytes().to_vec()));
        let scenarios = [
            (
                "date_bool",
                taken("date", "'2024-01-02'", "boolean", ""),
                date_as_time(),
            ),
            (
                "int_bool",
                taken("int", "42", "boolean", ""),
                Some(RivetValue::Int(42)),
            ),
            (
                "bytea_text",
                taken("bytea", bytes, "text", ""),
                Some(RivetValue::Bytes(vec![1, 2, 255])),
            ),
            (
                "int_bigint",
                taken("int", "42", "bigint", ""),
                Some(RivetValue::Int(42)),
            ),
            (
                "text_bool",
                taken("text", "'hello'", "boolean", ""),
                text("hello"),
            ),
            (
                "text_bytea",
                taken("text", "'hello'", "bytea", ""),
                text("hello"),
            ),
            ("text_int", taken("text", "'007'", "int", ""), text("007")),
            (
                "date_retyped",
                taken("date", "'2024-01-02'", "boolean", to_text),
                text("2024-01-02"),
            ),
            (
                "date_kept",
                retyped("date", "'2024-01-02'", "timestamp"),
                date_as_time(),
            ),
            (
                "text_kept",
                retyped("text", "'42'", "int USING b::int"),
                Some(RivetValue::Int(42)),
            ),
            (
                "bytea_enum",
                by_enum("bytea", bytes),
                Some(RivetValue::Bytes(vec![1, 2, 255])),
            ),
            (
                "date_moved_bool",
                taken(
                    "date",
                    "'2024-01-02'",
                    "boolean",
                    "ALTER TABLE t ALTER COLUMN b TYPE date",
                ),
                None,
            ),
            (
                "bytea_list",
                listed("bytea", r"ARRAY['\x0102ff'::bytea]::d[]", "text"),
                None,
            ),
            (
                "text_list",
                listed("text", "'{007}'", "int"),
                Some(RivetValue::Array(vec![text("007").unwrap()])),
            ),
            ("text_gone", gone("text", "'007'", "int"), None),
            ("bytea_gone", gone("bytea", bytes, "text"), None),
            (
                "bytea_gone_kept",
                (
                    taken("bytea", "", "", "").0,
                    format!("INSERT INTO t VALUES (1, {bytes}); {rename}"),
                ),
                Some(RivetValue::Bytes(vec![1, 2, 255])),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, (setup, after), want) in &scenarios {
            let got = events_after(tag, "", setup, after);
            let first = got.first().map(|e| (e.poison.clone(), last_cell(e)));
            let ok = match (&first, want) {
            (Some((None, cell)), Some(want)) => cell == want,
            (Some((Some(why), RivetValue::Null)), None) => {
                why.contains("public.t: column(s) [b (type d")
                    && why.contains("] hold a value written under a type name")
                    && why.contains("Re-baseline the stream in this order: first drop its slot (`SELECT pg_drop_replication_slot('")
            }
            _ => false,
        };
            if got.len() != 1 || !ok {
                diverged.push(format!("{tag}: got {first:?} of {} events", got.len()));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());

        let real_bool = events_after(
            "bool_real",
            "",
            &format!("CREATE TABLE t (id int PRIMARY KEY, b boolean); {RF}"),
            "INSERT INTO t VALUES (1, true), (2, false), (3, NULL)",
        );
        let cells: Vec<_> = real_bool
            .iter()
            .map(|e| (e.poison.is_none(), last_cell(e)))
            .collect();
        assert_eq!(
            cells,
            vec![
                (true, RivetValue::Bool(true)),
                (true, RivetValue::Bool(false)),
                (true, RivetValue::Null)
            ]
        );
        let real_bytea = events_after(
            "bytea_real",
            "",
            &format!("CREATE TABLE t (id int PRIMARY KEY, b bytea); {RF}"),
            "INSERT INTO t VALUES (1, '\\x0102ff'), (2, '\\x'), (3, NULL)",
        );
        let cells: Vec<_> = real_bytea
            .iter()
            .map(|e| (e.poison.is_none(), last_cell(e)))
            .collect();
        assert_eq!(
            cells,
            vec![
                (true, RivetValue::Bytes(vec![1, 2, 255])),
                (true, RivetValue::Bytes(vec![])),
                (true, RivetValue::Null)
            ]
        );
    }

    /// Live: a value under a label no catalog type bears, whose column now holds text, is delivered as the server's text, as before.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_value_under_a_label_no_type_bears_is_delivered_as_text_under_a_text_column() {
        let scenarios: [(&str, String, &str, &str); 6] = [
            (
                "enum_dropped",
                format!(
                    "CREATE TYPE mood AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, b mood); {RF}"
                ),
                "INSERT INTO t VALUES (1, 'a'); ALTER TABLE t ALTER COLUMN b TYPE text; DROP TYPE mood; INSERT INTO t VALUES (2, 'z')",
                "a",
            ),
            (
                "enum_renamed",
                format!(
                    "CREATE TYPE mood AS ENUM ('a','b'); CREATE TABLE t (id int PRIMARY KEY, b mood); {RF}"
                ),
                "INSERT INTO t VALUES (1, 'a'); ALTER TYPE mood RENAME TO mood2; INSERT INTO t VALUES (2, 'b')",
                "a",
            ),
            (
                "comp_renamed",
                format!(
                    "CREATE TYPE comp AS (a int, b text); CREATE TABLE t (id int PRIMARY KEY, b comp); {RF}"
                ),
                "INSERT INTO t VALUES (1, ROW(1,'x')); ALTER TYPE comp RENAME TO comp2; INSERT INTO t VALUES (2, ROW(2,'y'))",
                "(1,x)",
            ),
            (
                "range_custom_dropped",
                format!(
                    "CREATE TYPE fr AS RANGE (subtype=float8); CREATE TABLE t (id int PRIMARY KEY, b fr); {RF}"
                ),
                "INSERT INTO t VALUES (1, '[1.5,2.5)'); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; DROP TYPE fr; INSERT INTO t VALUES (2, 'x')",
                "[1.5,2.5)",
            ),
            (
                "dom_over_arr_of_dom_dropped",
                format!(
                    "CREATE DOMAIN di AS int; CREATE DOMAIN dia AS di[]; CREATE TABLE t (id int PRIMARY KEY, b dia); {RF}"
                ),
                "INSERT INTO t VALUES (1, '{1,2}'); ALTER TABLE t ALTER COLUMN b TYPE text USING b::text; DROP DOMAIN dia; DROP DOMAIN di; INSERT INTO t VALUES (2, 'x')",
                "{1,2}",
            ),
            (
                "dom_text_dropped",
                format!(
                    "CREATE DOMAIN d_t AS text; CREATE TABLE t (id int PRIMARY KEY, b d_t); {RF}"
                ),
                "INSERT INTO t VALUES (1, 'abc'); ALTER TABLE t ALTER COLUMN b TYPE text; DROP DOMAIN d_t; INSERT INTO t VALUES (2, 'z')",
                "abc",
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", &setup, after);
            let first = got.first().map(last_cell);
            if got.len() != 2
                || got.iter().any(|e| e.poison.is_some())
                || first != Some(RivetValue::Bytes(want.as_bytes().to_vec()))
            {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a list under a label no type bears, whose column now holds a list of text elements, is delivered element-wise as it was before the session read the catalog.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_list_under_a_label_no_type_bears_is_delivered_element_wise_under_a_text_list_column()
    {
        let mood = format!(
            "CREATE TYPE mood AS ENUM ('a','b','z'); CREATE TABLE t (id int PRIMARY KEY, m mood[]); {RF}"
        );
        let dom = format!(
            "CREATE DOMAIN d_t AS text; CREATE TABLE t (id int PRIMARY KEY, m d_t[]); {RF}"
        );
        let null = RivetValue::Null;
        let list = |xs: &[Option<&str>]| {
            RivetValue::Array(
                xs.iter()
                    .map(|x| {
                        x.map_or_else(
                            || null.clone(),
                            |v| RivetValue::Bytes(v.as_bytes().to_vec()),
                        )
                    })
                    .collect(),
            )
        };
        let scenarios: [(&str, &String, &str, RivetValue, RivetValue); 3] = [
            (
                "n_enum_arr_renamed",
                &mood,
                "INSERT INTO t VALUES (1, '{a,NULL,b}'); ALTER TYPE mood RENAME TO mood2; INSERT INTO t VALUES (2, '{b}')",
                list(&[Some("a"), None, Some("b")]),
                list(&[Some("b")]),
            ),
            (
                "n_enum_arr_dropped_textarr",
                &mood,
                "INSERT INTO t VALUES (1, '{a,b}'); ALTER TABLE t ALTER COLUMN m TYPE text[] USING m::text[]; DROP TYPE mood; INSERT INTO t VALUES (2, '{z}')",
                list(&[Some("a"), Some("b")]),
                list(&[Some("z")]),
            ),
            (
                "n_dom_text_arr_dropped_textarr",
                &dom,
                "INSERT INTO t VALUES (1, ARRAY['a','b']::d_t[]); ALTER TABLE t ALTER COLUMN m TYPE text[] USING m::text[]; DROP DOMAIN d_t; INSERT INTO t VALUES (2, ARRAY['z'])",
                list(&[Some("a"), Some("b")]),
                list(&[Some("z")]),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, first, second) in scenarios {
            let got = events_after(tag, "", setup, after);
            let cells: Vec<_> = got.iter().map(last_cell).collect();
            if got.len() != 2
                || got.iter().any(|e| e.poison.is_some())
                || cells != [first.clone(), second.clone()]
            {
                diverged.push(format!(
                    "{tag}: want {first:?} then {second:?}, got {cells:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: an array under a label no type bears, whose column now holds an array the server prints as text, is delivered as the server's text, and a renamed domain over a list as the list it is.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_an_array_under_a_label_no_type_bears_is_delivered_as_the_server_text_under_a_text_array_column()
     {
        let table = |dom: &str, base: &str, col: &str| {
            format!(
                "CREATE EXTENSION IF NOT EXISTS citext; CREATE DOMAIN {dom} AS {base}; CREATE TABLE t (id int PRIMARY KEY, m {col}); {RF}"
            )
        };
        let text_dom = table("d_t", "text", "d_t[]");
        let varchar_dom = table("d_v", "varchar(10)", "d_v[]");
        let int_dom = table("d_i", "int", "d_i[]");
        let citext_dom = table("dc", "citext", "dc[]");
        let list_dom = table("d_ta", "text[]", "d_ta");
        let bytea_dom = table("d_bin", "bytea", "d_bin[]");
        let text = |t: &str| RivetValue::Bytes(t.as_bytes().to_vec());
        let scenarios: [(&str, &String, &str, RivetValue); 6] = [
            (
                "n_dom_text_arr_renamed",
                &text_dom,
                "INSERT INTO t VALUES (1, ARRAY['a',NULL,'b']::d_t[]); ALTER DOMAIN d_t RENAME TO d_t2; INSERT INTO t VALUES (2, ARRAY['z']::d_t2[])",
                text("{a,NULL,b}"),
            ),
            (
                "n_dom_varchar_arr_renamed",
                &varchar_dom,
                "INSERT INTO t VALUES (1, ARRAY['ab',NULL,'c,d']::d_v[]); ALTER DOMAIN d_v RENAME TO d_v2; INSERT INTO t VALUES (2, ARRAY['z']::d_v2[])",
                text("{ab,NULL,\"c,d\"}"),
            ),
            (
                "n_dom_int_arr_renamed",
                &int_dom,
                "INSERT INTO t VALUES (1, ARRAY[1,NULL,2]::d_i[]); ALTER DOMAIN d_i RENAME TO d_i2; INSERT INTO t VALUES (2, ARRAY[3]::d_i2[])",
                text("{1,NULL,2}"),
            ),
            (
                "n_dom_citext_arr_dropped_citextarr",
                &citext_dom,
                "INSERT INTO t VALUES (1, ARRAY['Ab','x,y']::dc[]); ALTER TABLE t ALTER COLUMN m TYPE citext[] USING m::citext[]; DROP DOMAIN dc; INSERT INTO t VALUES (2, ARRAY['q']::citext[])",
                text("{Ab,\"x,y\"}"),
            ),
            (
                "n_dom_bytea_arr_renamed",
                &bytea_dom,
                "INSERT INTO t VALUES (1, ARRAY['\\x0102ff'::d_bin]); ALTER DOMAIN d_bin RENAME TO d_bin2; INSERT INTO t VALUES (2, ARRAY['\\x03'::d_bin2])",
                text("{\"\\\\x0102ff\"}"),
            ),
            (
                "vf_dom_over_textarr_renamed",
                &list_dom,
                "INSERT INTO t VALUES (1, ARRAY['a','b']::d_ta); ALTER DOMAIN d_ta RENAME TO d_ta2; INSERT INTO t VALUES (2, ARRAY['z']::d_ta2)",
                RivetValue::Array(vec![text("a"), text("b")]),
            ),
        ];
        let mut diverged = Vec::new();
        for (tag, setup, after, want) in scenarios {
            let got = events_after(tag, "", setup, after);
            let first = got.first().map(|e| (e.poison.is_some(), last_cell(e)));
            if got.len() != 2 || first != Some((false, want.clone())) {
                diverged.push(format!(
                    "{tag}: want {want:?}, got {first:?} of {} events",
                    got.len()
                ));
            }
        }
        assert_eq!(diverged, Vec::<String>::new());
    }

    /// Live: a bytea domain renamed or moved while a session is open decodes as the bytes it holds, by the name it bears now.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_domain_renamed_or_moved_under_an_open_session_decodes_by_the_name_it_bears_now() {
        let setup = format!(
            "CREATE DOMAIN d_bin AS bytea; CREATE TABLE t (id int PRIMARY KEY, b d_bin); {RF}"
        );
        for (tag, ddl) in [
            ("rename", "ALTER DOMAIN d_bin RENAME TO d_bin2"),
            ("move", "CREATE SCHEMA s; ALTER DOMAIN d_bin SET SCHEMA s"),
        ] {
            let after = format!(
                "INSERT INTO t VALUES (1, '\\x0102ff'); {ddl}; INSERT INTO t VALUES (2, '\\x03')"
            );
            let (got, _) = scenario_read(&format!("dom_{tag}"), "", &setup, &after, false, false);
            let cells: Vec<_> = got
                .iter()
                .map(|(_, a)| a.as_ref().and_then(|a| a.last()).cloned())
                .collect();
            assert_eq!(
                cells,
                [
                    Some(RivetValue::Bytes(vec![1, 2, 255])),
                    Some(RivetValue::Bytes(vec![3]))
                ],
                "{tag}"
            );
        }
    }

    /// Live: a user domain that shadows a built-in name through the search_path resolves as the domain, and the built-in it hides as the built-in.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_domain_shadowing_a_built_in_name_is_resolved_by_what_the_server_prints() {
        let got = events_after(
            "shadow_text",
            "search_path = public, pg_catalog",
            &format!(
                "CREATE DOMAIN public.text AS bytea; CREATE TABLE t (id int PRIMARY KEY, b public.text); {RF}"
            ),
            "INSERT INTO t VALUES (1, '\\x0102ff'); ALTER TABLE t ALTER COLUMN b TYPE bytea; INSERT INTO t VALUES (2, '\\x03')",
        );
        assert_eq!(got.len(), 2);
        assert!(got.iter().all(|e| e.poison.is_none()));
        assert_eq!(last_cell(&got[0]), RivetValue::Bytes(vec![1, 2, 255]));
        assert_eq!(last_cell(&got[1]), RivetValue::Bytes(vec![3]));
    }

    /// Live: a composite type created after the open and used by a column added to a captured table decodes as the catalog holds it: the server's text, as batch delivers it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_type_created_after_the_open_decodes_as_the_catalog_holds_it() {
        let (got, want) = scenario_matches_the_open_map(
            "created_after_open",
            "",
            "CREATE TABLE t (id int primary key, v text);",
            "CREATE TYPE cm AS (a int); ALTER TABLE t ADD COLUMN m cm[]; INSERT INTO t VALUES (1, 'x', ARRAY[ROW(1)::cm])",
            true,
        );
        assert_eq!(got, want);
        let literal = RivetValue::Bytes(b"{(1)}".to_vec());
        assert_eq!(got[0].1.as_ref().and_then(|a| a.last()), Some(&literal));
    }

    /// The transactions a database has counted once no session is in it and the count stands still.
    fn settled_transactions(admin: &mut Client, db: &str) -> i64 {
        for _ in 0..100 {
            let backends: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = $1",
                    &[&db],
                )
                .unwrap()
                .get(0);
            if backends == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let mut last = -1;
        for _ in 0..40 {
            admin
                .batch_execute("SELECT pg_stat_clear_snapshot()")
                .unwrap();
            let now: i64 = admin
            .query_one(
                "SELECT (xact_commit + xact_rollback)::bigint FROM pg_stat_database WHERE datname = $1",
                &[&db],
            )
            .unwrap()
            .get(0);
            if now == last {
                return now;
            }
            last = now;
            std::thread::sleep(std::time::Duration::from_millis(700));
        }
        last
    }

    /// The transactions one drain of `4 * rows` changes takes in four batches of `mode`, where `after` ran since the write.
    fn transactions_of_a_drain(tag: &str, mode: DrainMode, after: &str, rows: usize) -> i64 {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name(&format!("rivet_pgd_rd_{tag}"));
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let open = |mode| {
            PgChangeStream::open(
                &conn,
                &db,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(1),
                mode,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap()
        };
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute("CREATE DOMAIN d AS date; CREATE TABLE t (id int PRIMARY KEY, b d)")
            .unwrap();
        text_slot(&conn, &db);
        settle_the_horizon(&mut c, &db);
        for batch in 0..4 {
            c.batch_execute(&format!(
            "INSERT INTO t SELECT {batch} * {rows} + g, '2024-01-02' FROM generate_series(1, {rows}) g"
        ))
        .unwrap();
        }
        c.batch_execute(after).unwrap();
        drop(c);
        let before = settled_transactions(&mut admin, &db);
        let mut stream = open(mode);
        let mut events = 0;
        while let Some(ev) = stream.next().map(Next::change).transpose() {
            let ev = ev.unwrap();
            assert_eq!(
                (ev.poison.clone(), last_cell(&ev)),
                (None, map_pg_value("date", "2024-01-02", true).unwrap()),
                "{tag}"
            );
            events += 1;
            if ev.committed {
                stream.ack(&ev.position).unwrap();
            }
        }
        drop(stream);
        let txs = settled_transactions(&mut admin, &db) - before;
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&db])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        assert_eq!(events, 4 * rows, "{tag}");
        txs
    }

    /// Live: the statements a drain sends do not grow with its rows; a type name in doubt adds two for each batch that holds it, and no more.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_the_catalog_reads_of_a_drain_do_not_grow_with_its_rows() {
        let retyped = |to: &str| format!("ALTER TABLE t ALTER COLUMN b TYPE {to}");
        let of = |tag: &str, mode: fn() -> DrainMode, after: &str| {
            let (few, many) = std::thread::scope(|s| {
                let runs = [20, 20, 1000, 1000]
                    .map(|rows| s.spawn(move || transactions_of_a_drain(tag, mode(), after, rows)));
                let [a, b, c, d] = runs.map(|run| run.join().unwrap());
                (a.min(b), c.min(d))
            });
            eprintln!("{tag}: 80 changes in {few} transactions, 4000 in {many}");
            assert!(
                (many - few).abs() <= STRAY_TRANSACTIONS,
                "{tag}: 80 changes took {few} transactions and 4000 took {many}: a read is sent for each row"
            );
            few
        };
        of("unbounded", || DrainMode::Continuous, &retyped("date"));
        let agreed = of("agreed", || DrainMode::BoundedAtOpen, &retyped("date"));
        let doubt = of("doubt", || DrainMode::BoundedAtOpen, &retyped("timestamp"));
        assert!(
            (doubt - agreed - 2 * 4).abs() <= STRAY_TRANSACTIONS,
            "a name in doubt in each of 4 batches: {doubt} transactions against {agreed}, not two more per batch"
        );
    }

    /// The transactions an autovacuum visit may add to a database's count.
    const STRAY_TRANSACTIONS: i64 = 3;

    /// Live: in both readers, a value written while an unbounded drain runs, under a name another type took meanwhile, is read by the type that wrote it.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_type_that_changes_while_an_unbounded_drain_runs_is_read_as_it_is_now() {
        for text in [true, false] {
            let mut admin = Client::connect(CONN, NoTls).unwrap();
            let db = crate::object_name::unique_name("rivet_pgd_follow");
            admin
                .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
                .unwrap();
            admin
                .batch_execute(&format!("CREATE DATABASE {db}"))
                .unwrap();
            let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
            let mut c = Client::connect(&conn, NoTls).unwrap();
            c.batch_execute("CREATE DOMAIN d AS int; CREATE TABLE t (id int PRIMARY KEY, b d)")
                .unwrap();
            if text {
                text_slot(&conn, &db);
            }
            let mut stream = PgChangeStream::open(
                &conn,
                &db,
                PriorRun::default(),
                None,
                crate::source::cdc::PeekBound::Sized(1),
                DrainMode::Continuous,
                &["public.t".to_string()],
                None,
                None,
                None,
            )
            .unwrap();
            c.batch_execute("INSERT INTO t VALUES (1, 42)").unwrap();
            let first = stream
                .next()
                .map(Next::change)
                .transpose()
                .unwrap()
                .unwrap();
            stream.ack(&first.position).unwrap();
            c.batch_execute(
                "ALTER TABLE t ALTER COLUMN b TYPE int; DROP DOMAIN d; CREATE DOMAIN d AS text; \
         ALTER TABLE t ALTER COLUMN b TYPE d; INSERT INTO t VALUES (2, '007')",
            )
            .unwrap();
            let second = stream
                .next()
                .map(Next::change)
                .transpose()
                .unwrap()
                .unwrap();
            drop(stream);
            drop(c);
            admin
                .execute("SELECT pg_drop_replication_slot($1)", &[&db])
                .ok();
            admin
                .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
                .unwrap();
            assert_eq!(
                [&first, &second].map(|e| (e.poison.clone(), last_cell(e))),
                [
                    (None, RivetValue::Int(42)),
                    (None, RivetValue::Bytes(b"007".to_vec()))
                ],
                "text reader: {text}"
            );
        }
    }

    /// Live: a session that opens and then reads 300 rows carrying the label of a composite type renamed after the open and 300 carrying the label of one dropped after it commits a handful of transactions, counted once every backend of the database has exited and flushed its statistics.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_label_the_catalog_does_not_hold_is_asked_once_per_session() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name("rivet_pgd_neg");
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut setup = Client::connect(&conn, NoTls).unwrap();
        setup.batch_execute(COMP_TABLE).unwrap();
        drop(setup);
        text_slot(&conn, &slot);
        let before = settled_transactions(&mut admin, &db);
        let mut stream = PgChangeStream::open(
            &conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.t".to_string()],
            None,
            None,
            None,
        )
        .unwrap();
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(
        "ALTER TYPE comp RENAME TO comp2; \
         INSERT INTO t SELECT g, ARRAY[ROW(g,'x')::comp2] FROM generate_series(1,300) g; \
         CREATE TYPE comp3 AS (a int, b text); ALTER TABLE t ADD COLUMN d comp3[]; \
         INSERT INTO t (id, d) SELECT 1000 + g, ARRAY[ROW(g,'y')::comp3] FROM generate_series(1,300) g; \
         ALTER TABLE t DROP COLUMN d; DROP TYPE comp3; \
         ALTER TABLE t ADD COLUMN v text; INSERT INTO t (id, v) VALUES (2000, 'z')",
    )
    .unwrap();
        let mut events = 0;
        while let Some(ev) = stream.next().map(Next::change).transpose() {
            ev.unwrap();
            events += 1;
        }
        drop(stream);
        drop(c);
        let txs = settled_transactions(&mut admin, &db) - before;
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        eprintln!("{events} events read in {txs} transactions");
        assert_eq!(events, 601);
        assert!(
            txs < LABEL_LOOKUP_TRANSACTION_CEILING,
            "601 events read in {txs} transactions, over {LABEL_LOOKUP_TRANSACTION_CEILING}: a label the catalog does not hold is asked again for each row"
        );
    }

    /// Live: a session under a role with no USAGE on the schema of a changed table's array type delivers the captured table's rows as the whole-catalog map does, where the slot also holds a change of that schema.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_role_without_usage_on_a_schema_reads_past_its_array_labels() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name("rivet_pgd_role");
        let role = crate::object_name::unique_name("rvt_pgd");
        let slot = db.clone();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        admin
            .batch_execute(&format!(
                "CREATE ROLE {role} LOGIN REPLICATION PASSWORD 'pw'"
            ))
            .unwrap();
        let base = CONN.rsplit_once('/').unwrap().0;
        let conn = format!("{base}/{db}");
        let role_conn = format!(
            "{}/{db}",
            base.replacen("rivet:rivet@", &format!("{role}:pw@"), 1)
        );
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute(&format!(
            "CREATE SCHEMA secret; CREATE TYPE secret.mood AS ENUM ('a', 'b'); \
         CREATE TABLE secret.s (id INT PRIMARY KEY, m secret.mood[]); \
         CREATE TABLE public.pgd_role_t (id INT PRIMARY KEY, ip inet[], v TEXT); \
         GRANT SELECT ON public.pgd_role_t TO {role}"
        ))
        .unwrap();
        text_slot(&conn, &slot);
        let opened = PgChangeStream::open(
            &role_conn,
            &slot,
            PriorRun::default(),
            None,
            crate::source::cdc::PeekBound::Sized(10_000),
            DrainMode::Continuous,
            &["public.pgd_role_t".to_string()],
            None,
            None,
            None,
        );
        let mut got = Vec::new();
        let mut failures = Vec::new();
        let mut whole = None;
        if let Ok(mut stream) = opened {
            whole = Some(whole_map(&mut c));
            c.batch_execute(
                "INSERT INTO secret.s VALUES (1, '{a,b}'); \
             INSERT INTO public.pgd_role_t VALUES (1, '{10.0.0.1}', 'x')",
            )
            .unwrap();
            while let Some(ev) = stream.next().map(Next::change).transpose() {
                match ev {
                    Ok(ev) if ev.table == "pgd_role_t" => {
                        got.push((ev.image_names.clone(), ev.after.clone()));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        failures.push(format!("{e:#}"));
                        break;
                    }
                }
            }
        } else if let Err(e) = opened {
            failures.push(format!("open: {e:#}"));
        }
        let want = whole.map(|w| changes_under(&mut c, &slot, &["pgd_role_t"], &w));
        drop(c);
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .ok();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .unwrap();
        assert_eq!(failures, Vec::<String>::new(), "the stream stopped");
        assert_eq!(Some(&got), want.as_ref());
        assert_eq!(got.len(), 1, "{got:?}");
        let (names, after) = &got[0];
        let at = names.as_ref().unwrap().iter().position(|n| n == "ip");
        assert_eq!(
            at.and_then(|i| after.as_ref().and_then(|a| a.get(i))),
            Some(&RivetValue::Bytes(b"{10.0.0.1}".to_vec())),
            "{got:?}"
        );
    }

    type DecodedImage = (Option<std::sync::Arc<[String]>>, Option<Vec<RivetValue>>);

    /// The whole-catalog map: every domain and every array type of the server as it is now.
    fn whole_map(c: &mut Client) -> Domains {
        let mut k = TypeKnowledge::default();
        let rows: Vec<ReachedType> = c
        .query(
            "SELECT format_type(t.oid, NULL), CASE WHEN t.typtype = 'd' THEN format_type(t.typbasetype, NULL) END, t.oid, \
                    CASE WHEN t.typcategory = 'A' AND t.typelem <> 0 THEN e.typtype::text END \
               FROM pg_type t LEFT JOIN pg_type e ON e.oid = t.typelem \
              WHERE t.typtype = 'd' OR (t.typcategory = 'A' AND t.typelem <> 0)",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| ReachedType {
            label: r.get(0),
            base: r.get(1),
            oid: r.get(2),
            elem_typtype: r.get(3),
        })
        .collect();
        absorb_types(&mut k.domains, &mut k.known, &mut k.decided, rows);
        k.domains
    }

    /// Every change the slot holds, decoded by `whole`, cut to `tables`.
    fn changes_under(
        c: &mut Client,
        slot: &str,
        tables: &[&str],
        whole: &Domains,
    ) -> Vec<DecodedImage> {
        let rows = c
            .query(
                "SELECT lsn::text, data FROM pg_logical_slot_peek_changes($1, NULL, NULL)",
                &[&slot],
            )
            .unwrap();
        let mut want = Vec::new();
        for r in &rows {
            let (lsn, data): (String, String) = (r.get(0), r.get(1));
            if let Some(ev) = parse_test_decoding(&lsn, &data, whole).unwrap()
                && tables.contains(&ev.table.as_str())
            {
                want.push((ev.image_names.clone(), ev.after.clone()));
            }
        }
        want
    }
}
