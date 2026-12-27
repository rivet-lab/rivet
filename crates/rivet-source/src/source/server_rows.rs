/// The rows a server answered a statistics statement with, each cell as text.
#[derive(Debug, PartialEq)]
pub struct ServerRows {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
}
