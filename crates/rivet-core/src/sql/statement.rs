//! The text a source is sent, as a type only the dialect builds.

/// One statement for a source: the dialect spells it, so a text put together anywhere else is not one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Statement(String);

impl Statement {
    /// The statement whose text the dialect has just spelled.
    pub(in crate::sql) fn spelled(text: String) -> Self {
        Self(text)
    }

    /// A text its owner spelled: the operator's `query:`, read by the config, or an engine crate's own statement. `make lint-ast` refuses this name in every other crate.
    pub fn spelled_by_owner(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// A text a test asks a source with.
    #[cfg(any(test, feature = "testkit"))]
    pub fn in_test(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// The text alone, for a record or a message.
    pub fn into_text(self) -> String {
        self.0
    }
}

impl std::ops::Deref for Statement {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Statement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl PartialEq<&str> for Statement {
    fn eq(&self, text: &&str) -> bool {
        self.0 == *text
    }
}

impl PartialEq<String> for Statement {
    fn eq(&self, text: &String) -> bool {
        self.0 == *text
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::statement::Statement;

    #[test]
    fn a_statement_equals_its_own_text_only() {
        let asked = Statement::in_test("SELECT 1");
        assert_eq!(asked, "SELECT 1");
        assert_eq!(asked, "SELECT 1".to_string());
        assert_ne!(asked, "SELECT 2");
        assert_ne!(asked, "SELECT 2".to_string());
    }
}
