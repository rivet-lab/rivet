//! What the server logs of a row before its change, and what is told when it logs no key.

/// What a table's replica identity puts in the old image of an UPDATE and a DELETE.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum OldImage {
    WholeRow,
    PrimaryKey,
    IndexColumns,
    NoKey(NoOldKey),
}

/// Why a table's changes carry no old image at all.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum NoOldKey {
    IdentityNothing,
    DroppedIdentityIndex,
    DeferrableKey,
    NoPrimaryKey,
}

/// The old image `relreplident` gives: `pk_immediate` is the primary key's `indimmediate`, `identity_index` whether an `indisreplident` index exists.
pub(crate) fn old_image(
    relreplident: &str,
    pk_immediate: Option<bool>,
    identity_index: bool,
) -> OldImage {
    match (relreplident, pk_immediate) {
        ("f", _) => OldImage::WholeRow,
        ("i", _) if identity_index => OldImage::IndexColumns,
        ("i", _) => OldImage::NoKey(NoOldKey::DroppedIdentityIndex),
        ("n", _) => OldImage::NoKey(NoOldKey::IdentityNothing),
        (_, Some(true)) => OldImage::PrimaryKey,
        (_, Some(false)) => OldImage::NoKey(NoOldKey::DeferrableKey),
        (_, None) => OldImage::NoKey(NoOldKey::NoPrimaryKey),
    }
}

/// Why `table`'s changes carry no old image, and the statement that gives them one.
pub(crate) fn no_old_key_cause(table: &str, why: NoOldKey) -> (String, String) {
    match why {
        NoOldKey::IdentityNothing => (
            "has REPLICA IDENTITY NOTHING".to_string(),
            format!(
                "Run `ALTER TABLE {table} REPLICA IDENTITY FULL;`, or `ALTER TABLE {table} \
                 REPLICA IDENTITY DEFAULT;` if it has a primary key"
            ),
        ),
        NoOldKey::DroppedIdentityIndex => (
            "has REPLICA IDENTITY USING INDEX on an index that no longer exists, which PostgreSQL \
             treats as NOTHING"
                .to_string(),
            format!(
                "Run `ALTER TABLE {table} REPLICA IDENTITY FULL;`, or `ALTER TABLE {table} \
                 REPLICA IDENTITY USING INDEX <index>;` on an existing unique index of NOT NULL \
                 columns"
            ),
        ),
        NoOldKey::DeferrableKey => (
            "has a DEFERRABLE primary key, which PostgreSQL does not use as the replica identity"
                .to_string(),
            format!(
                "Run `ALTER TABLE {table} REPLICA IDENTITY FULL;` (the key stays deferrable), or \
                 `ALTER TABLE {table} REPLICA IDENTITY USING INDEX <index>;` on a non-deferrable \
                 unique index of the key columns (that index checks uniqueness row by row, so it \
                 rejects a statement such as `SET id = id + 1`)"
            ),
        ),
        NoOldKey::NoPrimaryKey => (
            "has no primary key and REPLICA IDENTITY DEFAULT".to_string(),
            format!("Run `ALTER TABLE {table} REPLICA IDENTITY FULL;`, or give it a primary key"),
        ),
    }
}

/// The run-start warning for a captured table whose changes carry no old image, with its remedy.
pub(crate) fn no_old_key_warning(table: &str, why: NoOldKey) -> String {
    let (cause, remedy) = no_old_key_cause(table, why);
    format!(
        "table {table} {cause}, so an UPDATE carries no old values and a DELETE carries no \
         columns at all: a DELETE retracts nothing downstream, and an UPDATE that changes the key \
         leaves the old key live. {remedy}"
    )
}

/// The delete-image verdict over the captured tables whose DELETE carries only a key.
pub(crate) fn row_image_verdict(images: &[(String, OldImage)]) -> crate::source::cdc::RowImage {
    use crate::source::cdc::RowImage;
    let keyed: Vec<String> = images
        .iter()
        .filter_map(|(t, img)| match img {
            OldImage::PrimaryKey => Some(format!("{t} (its primary key)")),
            OldImage::IndexColumns => Some(format!(
                "{t} (its replica identity index's columns; an UPDATE that changes a key column \
                 outside that index stays one update)"
            )),
            OldImage::WholeRow | OldImage::NoKey(_) => None,
        })
        .collect();
    if keyed.is_empty() {
        return RowImage::Whole;
    }
    let statements: Vec<String> = images
        .iter()
        .filter(|(_, img)| matches!(img, OldImage::PrimaryKey | OldImage::IndexColumns))
        .map(|(t, _)| format!("ALTER TABLE {t} REPLICA IDENTITY FULL;"))
        .collect();
    RowImage::KeyOnlyDeletes {
        why: format!(
            "{} of the captured table(s) put only a key in a DELETE, while INSERT and UPDATE keep \
             their whole new-row image: {}. If the before-image matters, run `{}`",
            keyed.len(),
            keyed.join(", "),
            statements.join(" ")
        ),
    }
}

#[cfg(test)]
mod tests {

    /// Each replica identity and primary key maps to the old image PostgreSQL logs for it.
    #[test]
    fn old_image_follows_the_replica_identity_and_the_key() {
        use crate::source::postgres::cdc::old_image::{NoOldKey::*, OldImage::*, old_image};
        for (ident, pk, index, want) in [
            ("f", Some(false), false, WholeRow),
            ("f", None, false, WholeRow),
            ("i", Some(true), true, IndexColumns),
            ("i", Some(true), false, NoKey(DroppedIdentityIndex)),
            ("n", Some(true), false, NoKey(IdentityNothing)),
            ("d", Some(true), false, PrimaryKey),
            ("d", Some(false), false, NoKey(DeferrableKey)),
            ("d", None, false, NoKey(NoPrimaryKey)),
        ] {
            assert_eq!(old_image(ident, pk, index), want, "{ident} {pk:?} {index}");
        }
    }

    /// Each no-old-image warning names the table, the cause, what is lost, and a remedy.
    #[test]
    fn the_no_old_key_warnings_name_the_table_the_cause_and_the_remedy() {
        use crate::source::postgres::cdc::old_image::{NoOldKey::*, no_old_key_warning};
        let lost = "so an UPDATE carries no old values and a DELETE carries no columns at all: a \
                    DELETE retracts nothing downstream, and an UPDATE that changes the key leaves \
                    the old key live.";
        assert_eq!(
            no_old_key_warning("s.t1", DeferrableKey),
            format!(
                "table s.t1 has a DEFERRABLE primary key, which PostgreSQL does not use as the \
                 replica identity, {lost} Run `ALTER TABLE s.t1 REPLICA IDENTITY FULL;` (the key \
                 stays deferrable), or `ALTER TABLE s.t1 REPLICA IDENTITY USING INDEX <index>;` on \
                 a non-deferrable unique index of the key columns (that index checks uniqueness \
                 row by row, so it rejects a statement such as `SET id = id + 1`)"
            )
        );
        assert_eq!(
            no_old_key_warning("s.t1", IdentityNothing),
            format!(
                "table s.t1 has REPLICA IDENTITY NOTHING, {lost} Run `ALTER TABLE s.t1 REPLICA \
                 IDENTITY FULL;`, or `ALTER TABLE s.t1 REPLICA IDENTITY DEFAULT;` if it has a \
                 primary key"
            )
        );
        assert_eq!(
            no_old_key_warning("s.t1", DroppedIdentityIndex),
            format!(
                "table s.t1 has REPLICA IDENTITY USING INDEX on an index that no longer exists, \
                 which PostgreSQL treats as NOTHING, {lost} Run `ALTER TABLE s.t1 REPLICA \
                 IDENTITY FULL;`, or `ALTER TABLE s.t1 REPLICA IDENTITY USING INDEX <index>;` on \
                 an existing unique index of NOT NULL columns"
            )
        );
        assert_eq!(
            no_old_key_warning("s.t1", NoPrimaryKey),
            format!(
                "table s.t1 has no primary key and REPLICA IDENTITY DEFAULT, {lost} Run `ALTER \
                 TABLE s.t1 REPLICA IDENTITY FULL;`, or give it a primary key"
            )
        );
    }

    /// #161: the delete-image verdict names only the tables whose DELETE carries just a key.
    #[test]
    fn row_image_verdict_both_directions() {
        use crate::source::cdc::RowImage;
        use crate::source::postgres::cdc::old_image::{NoOldKey, OldImage, row_image_verdict};
        assert!(matches!(row_image_verdict(&[]), RowImage::Whole));
        let whole_or_none = [
            ("a.full".to_string(), OldImage::WholeRow),
            (
                "a.none".to_string(),
                OldImage::NoKey(NoOldKey::IdentityNothing),
            ),
        ];
        assert!(matches!(row_image_verdict(&whole_or_none), RowImage::Whole));
        let mut images = whole_or_none.to_vec();
        images.push(("public.orders".into(), OldImage::PrimaryKey));
        images.push(("public.items".into(), OldImage::IndexColumns));
        match row_image_verdict(&images) {
            RowImage::KeyOnlyDeletes { why } => assert_eq!(
                why,
                "2 of the captured table(s) put only a key in a DELETE, while INSERT and UPDATE \
                 keep their whole new-row image: public.orders (its primary key), public.items \
                 (its replica identity index's columns; an UPDATE that changes a key column \
                 outside that index stays one update). If the before-image matters, run \
                 `ALTER TABLE public.orders REPLICA IDENTITY FULL; ALTER TABLE public.items \
                 REPLICA IDENTITY FULL;`"
            ),
            other @ (RowImage::Whole | RowImage::Partial { .. }) => {
                panic!("a key-only identity must warn, got {other:?}")
            }
        }
    }
}
