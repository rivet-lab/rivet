//! The relation of a simple Postgres `SELECT … FROM <table>` query, as a `regclass` literal.

/// The `<schema>.<table>` (or `<table>`) literal to cast to `regclass`: a part the query quoted stays quoted.
pub(super) fn try_parse_pg_simple_from_regclass_literal(query: &str) -> Option<String> {
    let read = crate::sql::shared_text(crate::sql::dialect::SqlEngine::Postgres, query);
    let parts = crate::sql::single_relation(&read, true)?;
    let segment = |p: &crate::sql::NamePart| match p.quoted {
        true => format!("\"{}\"", p.name.replace('"', "\"\"")),
        false => p.name.clone(),
    };
    (parts.len() <= 2).then(|| parts.iter().map(segment).collect::<Vec<_>>().join("."))
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::from_parse::try_parse_pg_simple_from_regclass_literal;

    #[test]
    fn parse_simple_from_unqualified_table_alias_where() {
        let q = "SELECT id, amount\nFROM transactions t\nWHERE x = 1";
        assert_eq!(
            try_parse_pg_simple_from_regclass_literal(q).as_deref(),
            Some("transactions")
        );
    }

    #[test]
    fn parse_simple_from_qualified() {
        let q = "SELECT id FROM public.orders WHERE 1=1";
        assert_eq!(
            try_parse_pg_simple_from_regclass_literal(q).as_deref(),
            Some("public.orders")
        );
    }

    #[test]
    fn a_table_inside_an_escape_string_is_not_the_one_read() {
        let q = r"SELECT E'it\'s from low w' AS n FROM public.orders";
        assert_eq!(
            try_parse_pg_simple_from_regclass_literal(q).as_deref(),
            Some("public.orders")
        );
    }

    #[test]
    fn parse_only_prefix() {
        let q = "SELECT * FROM ONLY inventory.items";
        assert_eq!(
            try_parse_pg_simple_from_regclass_literal(q).as_deref(),
            Some("inventory.items")
        );
    }

    #[test]
    fn join_rejected() {
        assert!(
            try_parse_pg_simple_from_regclass_literal("SELECT * FROM a INNER JOIN b USING (id)")
                .is_none()
        );
    }

    #[test]
    fn subquery_from_rejected() {
        assert!(
            try_parse_pg_simple_from_regclass_literal("SELECT * FROM (SELECT * FROM foo) s")
                .is_none()
        );
    }

    /// A quoted part keeps its quotes for the `regclass` cast, a name of three parts is not one, and a comment is never the relation.
    #[test]
    fn the_regclass_literal_quotes_what_the_query_quoted_and_skips_comments() {
        let lit = |q: &str| try_parse_pg_simple_from_regclass_literal(q);
        assert_eq!(lit("SELECT a FROM \"My T\"").as_deref(), Some("\"My T\""));
        assert_eq!(
            lit("SELECT a FROM s.\"a\"\"b\" x").as_deref(),
            Some("s.\"a\"\"b\"")
        );
        assert_eq!(lit("SELECT a FROM db.s.t"), None);
        assert_eq!(lit("SELECT a FROM t;").as_deref(), Some("t"));
        for q in [
            "SELECT amount -- rows from the last week\nFROM t",
            "SELECT amount\n-- taken from legacy\nFROM t",
            "SELECT amount /* from b */ FROM t",
            "select amount from t -- from b",
            "SELECT amount FROM t /* from b */",
        ] {
            assert_eq!(lit(q).as_deref(), Some("t"), "{q:?}");
        }
    }
}
