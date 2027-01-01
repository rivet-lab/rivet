//! The column that carries the source type of a key column whose text alone does not tell two keys apart.

/// What the native type of such a column starts with, before the name of the key column.
const TYPE_OF: &str = "type of ";

/// The native type of a key column that holds values of several source types.
pub const KEY_OF_MANY_TYPES: &str = "mixed";

/// The native type of the column that carries the source type of key column `key`.
pub fn key_type_native(key: &str) -> String {
    format!("{TYPE_OF}{key}")
}

/// `key` with the column that carries the type of one of its columns, for `columns` given as (name, native type).
pub fn with_key_types<'a>(
    mut key: Vec<String>,
    columns: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<String> {
    for (name, native) in columns {
        let types_a_key = native
            .strip_prefix(TYPE_OF)
            .is_some_and(|of| key.iter().any(|k| k == of));
        if seeded!("key-type-left-out-of-the-key", false, types_a_key)
            && !key.iter().any(|k| k == name)
        {
            key.push(name.to_string());
        }
    }
    key
}

/// The column of `key` that holds values of several source types with no column beside it to tell them apart, for `columns` given as (name, native type).
pub fn untold_key_column<'a>(key: &'a [String], columns: &[(&str, &str)]) -> Option<&'a str> {
    let native_is = |name: &str, native: &str| columns.contains(&(name, native));
    let typed = |k: &str| {
        let of = key_type_native(k);
        columns.iter().any(|(_, native)| *native == of)
    };
    let untold = |k: &&String| native_is(k, KEY_OF_MANY_TYPES) && !typed(k);
    key.iter().find(untold).map(String::as_str)
}

#[cfg(test)]
mod tests {
    use crate::types::key_type::{
        KEY_OF_MANY_TYPES, key_type_native, untold_key_column, with_key_types,
    };

    /// A key column of many types is told apart only by the column that types it.
    #[test]
    fn a_key_column_of_many_types_needs_the_column_that_types_it() {
        let key = ["a".to_string(), "k".to_string()];
        let (of_k, of_a) = (key_type_native("k"), key_type_native("a"));
        let many = [("a", "text"), ("k", KEY_OF_MANY_TYPES)];
        assert_eq!(untold_key_column(&key, &many), Some("k"));
        assert_eq!(untold_key_column(&key[..1], &many), None);
        let beside = |native| [many[0], many[1], ("t", native)];
        assert_eq!(untold_key_column(&key, &beside(&of_k)), None);
        assert_eq!(untold_key_column(&key, &beside(&of_a)), Some("k"));
    }

    /// A key takes the column that types it once, and no column that types another or none.
    #[test]
    fn a_key_takes_the_column_that_types_it() {
        let native = key_type_native("_id");
        let columns = [
            ("_id", "mixed"),
            ("_id_type", native.as_str()),
            ("x", "text"),
        ];
        let key = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let typed = key(&["_id", "_id_type"]);
        assert_eq!(with_key_types(key(&["_id"]), columns), typed);
        assert_eq!(with_key_types(typed.clone(), columns), typed);
        assert_eq!(with_key_types(key(&["x"]), columns), key(&["x"]));
        assert_eq!(
            with_key_types(key(&["_id"]), [("_id", "mixed"), ("x", "text")]),
            key(&["_id"])
        );
    }
}
