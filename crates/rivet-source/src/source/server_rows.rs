/// The rows a server answered a statistics statement with, each cell as text.
#[derive(Debug, PartialEq)]
pub struct ServerRows {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
    /// What the rows do not show by themselves, such as sessions the login may not see.
    pub note: Option<String>,
}
