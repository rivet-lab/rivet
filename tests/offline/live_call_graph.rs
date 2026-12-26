//! ONE name-mention call graph over the live suite's sources, read by every guard that grades what a live test reaches.

use std::collections::{HashMap, HashSet};
use std::path::Path;

/// The identifier run that starts `text`.
pub fn ident(text: &str) -> String {
    text.chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_')
        .collect()
}

/// The name a `fn` line declares, through any visibility and the `const`, `async`, `unsafe` and `extern` qualifiers, or None for any other line.
pub fn fn_name(line: &str) -> Option<String> {
    let mut rest = line;
    if let Some(after) = rest.strip_prefix("pub") {
        rest = match after.strip_prefix('(') {
            Some(path) => path.split_once(')')?.1,
            None => after,
        };
        rest = rest.strip_prefix(char::is_whitespace)?;
    }
    for qualifier in ["const ", "async ", "unsafe "] {
        rest = rest.strip_prefix(qualifier).unwrap_or(rest);
    }
    if let Some(after) = rest.strip_prefix("extern ") {
        rest = match after.strip_prefix('"') {
            Some(abi) => abi.split_once('"')?.1.trim_start(),
            None => after,
        };
    }
    rest.strip_prefix("fn ").map(ident)
}

/// The line after a fn whose head is line `at` at `indent`: the head line itself when it ends the item, else the line of the closing `}` at the head's indent, else the next fn head at that indent or less.
fn body_end(lines: &[&str], at: usize, indent: usize) -> usize {
    let head = lines[at].trim_end();
    if head.ends_with('}') || head.ends_with(';') {
        return at + 1;
    }
    for (j, line) in lines.iter().enumerate().skip(at + 1) {
        let rest = line.trim_start();
        if rest.is_empty() || line.len() - rest.len() > indent {
            continue;
        }
        if rest.starts_with('}') {
            return j + 1;
        }
        if fn_name(rest).is_some() {
            return j;
        }
    }
    lines.len()
}

/// Every `fn` of a source text at any indent, an impl method or a `mod` fn included: each definition's name and comment-free text up to its closing brace, in source order; with the names that carry `#[test]`.
fn fn_bodies(src: &str) -> (Vec<(String, String)>, HashSet<String>) {
    let lines: Vec<&str> = src.lines().collect();
    let heads: Vec<(usize, usize, String)> = lines
        .iter()
        .enumerate()
        .filter_map(|(at, line)| {
            let rest = line.trim_start();
            fn_name(rest).map(|name| (at, line.len() - rest.len(), name))
        })
        .collect();
    let mut tests = HashSet::new();
    let mut out: Vec<(String, String)> = Vec::new();
    for (at, indent, name) in &heads {
        let end = body_end(&lines, *at, *indent);
        let carries_test = lines[..*at]
            .iter()
            .rev()
            .map(|l| l.trim())
            .take_while(|l| l.starts_with("#[") || l.starts_with("//"))
            .any(|l| l == "#[test]");
        if carries_test {
            tests.insert(name.clone());
        }
        let mut body = String::new();
        for line in lines[*at..end]
            .iter()
            .filter(|l| !l.trim_start().starts_with("//"))
        {
            body.push_str(line);
            body.push('\n');
        }
        out.push((name.clone(), body));
    }
    (out, tests)
}

/// Every identifier `body` mentions, as a call, a path segment, a turbofish or a fn passed as a value.
pub fn mentioned_names(body: &str) -> HashSet<&str> {
    body.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|w| !w.is_empty())
        .collect()
}

/// Every `macro_rules!` body and every `static` or `const` item that holds a closure or a fn pointer, as `(name, text)`: the shapes the name-mention graph has no node for.
fn opaque_items(src: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut lines = src.lines().peekable();
    while let Some(line) = lines.next() {
        let head = line.trim_start();
        let item = head
            .strip_prefix("macro_rules! ")
            .map(|r| (ident(r), true))
            .or_else(|| {
                let rest = head
                    .strip_prefix("pub ")
                    .or_else(|| head.strip_prefix("pub(crate) "))
                    .unwrap_or(head);
                let rest = rest
                    .strip_prefix("static ")
                    .or_else(|| rest.strip_prefix("const "))?;
                let (ty, rhs) = rest.split_once('=').unwrap_or((rest, ""));
                let rhs = rhs.trim_start();
                let holds = ty.contains("fn(")
                    || ty.contains("Fn")
                    || rhs.starts_with('|')
                    || rhs.starts_with("move |");
                holds.then(|| (ident(rest), false))
            });
        let Some((name, is_macro)) = item else {
            continue;
        };
        let mut text = String::new();
        let mut depth = 0i32;
        let mut cur = Some(line);
        while let Some(l) = cur {
            text.push_str(l);
            text.push('\n');
            for c in l.chars() {
                match c {
                    '{' | '(' | '[' => depth += 1,
                    '}' | ')' | ']' => depth -= 1,
                    _ => {}
                }
            }
            if depth <= 0 && (is_macro || l.trim_end().ends_with(';')) {
                break;
            }
            cur = lines.next();
        }
        out.push((name, text));
    }
    out
}

/// One fn of the graph: the file it sits in, its name, its comment-free text and the words that text mentions.
struct Node {
    module: String,
    name: String,
    body: String,
    words: HashSet<String>,
    shared: bool,
}

/// The live suite's sources as one graph: each file's fns by name, and a node for every fn that is not a `#[test]`.
///
/// A body reaches a fn of its own file by any mention of the name; a fn of another file only when no other file defines the name, or the body writes the file's stem before it (`crate::stem::name`), so a name every impl repeats (`new`) does not join the whole tree.
pub struct Tree {
    own: HashMap<String, HashMap<String, String>>,
    nodes: Vec<Node>,
    by_name: HashMap<String, Vec<usize>>,
    callees: Vec<Vec<usize>>,
    opaque: Vec<(String, String)>,
}

impl Tree {
    /// The graph of `(module, source text)` pairs, the modules of `shared` being the support files every live file uses.
    pub fn from_sources(sources: &[(String, String)], shared: &[&str]) -> Self {
        let mut own = HashMap::new();
        let mut nodes: Vec<Node> = Vec::new();
        let mut opaque = Vec::new();
        for (module, src) in sources {
            opaque.extend(
                opaque_items(src)
                    .into_iter()
                    .map(|(name, text)| (format!("{module}::{name}"), text)),
            );
            let (defs, tests) = fn_bodies(src);
            let mut bodies: HashMap<String, String> = HashMap::new();
            for (name, body) in &defs {
                bodies.entry(name.clone()).or_default().push_str(body);
                if !tests.contains(name) {
                    let words = mentioned_names(body)
                        .into_iter()
                        .map(str::to_string)
                        .collect();
                    nodes.push(Node {
                        module: module.clone(),
                        name: name.clone(),
                        body: body.clone(),
                        words,
                        shared: shared.contains(&module.as_str()),
                    });
                }
            }
            own.insert(module.clone(), bodies);
        }
        let mut by_name: HashMap<String, Vec<usize>> = HashMap::new();
        for (id, n) in nodes.iter().enumerate() {
            by_name.entry(n.name.clone()).or_default().push(id);
        }
        let mut tree = Self {
            own,
            nodes,
            by_name,
            callees: Vec::new(),
            opaque,
        };
        tree.callees = (0..tree.nodes.len())
            .map(|id| {
                let n = &tree.nodes[id];
                tree.resolve(&n.module, &n.body, n.words.iter().map(String::as_str))
            })
            .collect();
        tree
    }

    /// The nodes the words of a text of file `module` name.
    fn resolve<'a>(
        &self,
        module: &str,
        text: &str,
        words: impl Iterator<Item = &'a str>,
    ) -> Vec<usize> {
        let mut out = Vec::new();
        for w in words {
            let Some(defs) = self.by_name.get(w) else {
                continue;
            };
            let here: Vec<usize> = defs
                .iter()
                .copied()
                .filter(|d| self.nodes[*d].module == module)
                .collect();
            if !here.is_empty() {
                out.extend(here);
            } else if defs.len() == 1 {
                out.extend(defs);
            } else {
                out.extend(
                    defs.iter()
                        .copied()
                        .filter(|d| text.contains(&format!("{}::{w}", self.nodes[*d].module))),
                );
            }
        }
        out
    }

    /// The graph of every `*.rs` file directly under `tests/live` and `tests/common`, each keyed by its file stem.
    pub fn read(root: &Path) -> Self {
        let (mut sources, mut shared): (Vec<(String, String)>, Vec<String>) =
            (Vec::new(), Vec::new());
        for dir in ["tests/live", "tests/common"] {
            let mut files: Vec<_> = std::fs::read_dir(root.join(dir))
                .unwrap_or_else(|e| panic!("read {dir}: {e}"))
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "rs"))
                .collect();
            files.sort();
            for f in files {
                let stem = f
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or_default()
                    .to_string();
                assert!(
                    !sources.iter().any(|(m, _): &(String, String)| *m == stem),
                    "tests/live and tests/common both hold a `{stem}.rs`; the graph keys files by stem"
                );
                let text = std::fs::read_to_string(&f)
                    .unwrap_or_else(|e| panic!("read {}: {e}", f.display()));
                if dir == "tests/common" {
                    shared.push(stem.clone());
                }
                sources.push((stem, text));
            }
        }
        let shared: Vec<&str> = shared.iter().map(String::as_str).collect();
        Self::from_sources(&sources, &shared)
    }

    /// `module::name` of every macro or closure-holding static whose text mentions one of `names`: a seam the graph cannot follow, which a guard refuses.
    pub fn opaque_mentioning(&self, names: &HashSet<&str>) -> Vec<&str> {
        self.opaque
            .iter()
            .filter(|(_, text)| mentioned_names(text).iter().any(|w| names.contains(w)))
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// The text of fn `name` in file `module`.
    pub fn body(&self, module: &str, name: &str) -> Option<&str> {
        self.own.get(module)?.get(name).map(String::as_str)
    }

    /// Every fn the text `seed` of file `module` reaches, and every fn those reach, transitively, never entering a fn named in `stop`.
    pub fn reached_from_text(&self, module: &str, seed: &str, stop: &[&str]) -> Vec<usize> {
        let (mut seen, mut out) = (HashSet::new(), Vec::new());
        let mut todo = self.resolve(module, seed, mentioned_names(seed).into_iter());
        while let Some(id) = todo.pop() {
            if stop.contains(&self.nodes[id].name.as_str()) || !seen.insert(id) {
                continue;
            }
            out.push(id);
            todo.extend(self.callees[id].iter().copied());
        }
        out
    }

    /// Every fn from which a mention of one of `words` is reached, itself included, never through a fn named in `stop`.
    pub fn leading_to(&self, words: &HashSet<&str>, stop: &[&str]) -> HashSet<usize> {
        let entered = |id: usize| !stop.contains(&self.nodes[id].name.as_str());
        let mut callers = vec![Vec::new(); self.nodes.len()];
        for (id, callees) in self.callees.iter().enumerate() {
            for callee in callees {
                callers[*callee].push(id);
            }
        }
        let mut todo: Vec<usize> = (0..self.nodes.len())
            .filter(|id| {
                self.nodes[*id]
                    .words
                    .iter()
                    .any(|w| words.contains(w.as_str()))
            })
            .collect();
        let mut out = HashSet::new();
        while let Some(id) = todo.pop() {
            if entered(id) && out.insert(id) {
                todo.extend(callers[id].iter().copied());
            }
        }
        out
    }

    /// Whether the text of fn `name` in file `module` names a fn of `toward`.
    pub fn names_one_of(&self, module: &str, name: &str, toward: &HashSet<usize>) -> bool {
        self.body(module, name).is_some_and(|own| {
            self.resolve(module, own, mentioned_names(own).into_iter())
                .iter()
                .any(|id| toward.contains(id))
        })
    }

    /// The text of fn `name` in file `module`, then every fn it reaches, never entering a fn named in `stop`.
    pub fn reached(&self, module: &str, name: &str, stop: &[&str]) -> Option<(&str, Vec<usize>)> {
        let own = self.body(module, name)?;
        Some((own, self.reached_from_text(module, own, stop)))
    }

    /// Every word the text of the fns `reached` mentions.
    pub fn words_of(&self, reached: &[usize]) -> HashSet<&str> {
        reached
            .iter()
            .flat_map(|id| self.nodes[*id].words.iter().map(String::as_str))
            .collect()
    }

    /// The text of each fn of `reached`.
    pub fn texts_of(&self, reached: &[usize]) -> Vec<&str> {
        reached
            .iter()
            .map(|id| self.nodes[*id].body.as_str())
            .collect()
    }

    /// The text of each fn of `reached` that mentions a word of `seam`, or whose name only one fn of the tree bears and which calls such a fn: the fns on a path to the seam, whose choice of engine decides what it reaches; a name many impls repeat (`url`, `exec`) carries no path.
    pub fn texts_toward(&self, reached: &[usize], seam: &HashSet<&str>) -> Vec<&str> {
        let mut on: HashSet<usize> = reached
            .iter()
            .copied()
            .filter(|id| {
                self.nodes[*id]
                    .words
                    .iter()
                    .any(|w| seam.contains(w.as_str()))
            })
            .collect();
        loop {
            let more: Vec<usize> = reached
                .iter()
                .copied()
                .filter(|id| {
                    !on.contains(id)
                        && self.by_name[&self.nodes[*id].name].len() == 1
                        && self.callees[*id].iter().any(|c| on.contains(c))
                })
                .collect();
            if more.is_empty() {
                break;
            }
            on.extend(more);
        }
        reached
            .iter()
            .filter(|id| on.contains(id))
            .map(|id| self.nodes[*id].body.as_str())
            .collect()
    }

    /// The text of each fn of `reached` that sits in a live file, not in the shared support: the fns a test file chooses its engines in.
    pub fn texts_of_live(&self, reached: &[usize]) -> Vec<&str> {
        reached
            .iter()
            .map(|id| &self.nodes[*id])
            .filter(|n| !n.shared)
            .map(|n| n.body.as_str())
            .collect()
    }

    /// The text of each fn of `reached` that sits in the file `module`: the fns the test's own file chooses its engines in.
    pub fn texts_in(&self, reached: &[usize], module: &str) -> Vec<&str> {
        reached
            .iter()
            .map(|id| &self.nodes[*id])
            .filter(|n| n.module == module)
            .map(|n| n.body.as_str())
            .collect()
    }
}

/// The closure follows a helper across files, stops at a named fn and ignores a comment.
#[test]
fn the_graph_follows_a_helper_across_files_and_stops_at_a_named_fn() {
    let tree = Tree::from_sources(&[
        (
            "a".into(),
            "#[test]\nfn t() {\n    one();\n}\nfn one() {\n    // hidden();\n    b::two();\n    shared::new();\n}\n".into(),
        ),
        (
            "b".into(),
            "pub fn two() {\n    three();\n}\nfn three() {\n    leaf_marker();\n}\nfn leaf_marker() {}\nfn hidden() {\n    hidden_marker();\n}\nfn hidden_marker() {}\nfn new() {\n    b_new_marker();\n}\nfn b_new_marker() {}\n#[test]\nfn one() {}\n".into(),
        ),
        (
            "c".into(),
            "fn new() {\n    c_new_marker();\n}\nfn c_new_marker() {}\n".into(),
        ),
    ], &["c"]);
    let (_, ids) = tree.reached("a", "t", &[]).unwrap();
    let reached = tree.texts_of(&ids).join("");
    assert!(reached.contains("leaf_marker()"), "{reached}");
    assert!(
        !reached.contains("hidden_marker"),
        "a comment is not a call"
    );
    assert!(
        !reached.contains("new_marker"),
        "a name two files define does not join them: {reached}"
    );
    let (_, cut) = tree.reached("a", "t", &["three"]).unwrap();
    assert!(!tree.texts_of(&cut).join("").contains("leaf_marker()"));
    assert!(tree.reached("a", "absent", &[]).is_none());
    let marker: HashSet<&str> = ["leaf_marker"].into_iter().collect();
    let leads = |stop: &[&str]| tree.names_one_of("a", "t", &tree.leading_to(&marker, stop));
    assert!(
        leads(&[]),
        "the backward walk finds the test the forward walk starts from"
    );
    assert!(!leads(&["three"]), "the backward walk enters a named fn");
    let qualified = tree.reached_from_text("a", "c::new();", &[]);
    assert!(tree.texts_of(&qualified).join("").contains("c_new_marker"));
}

/// A macro or a closure-holding static that mentions a seam name is found.
#[test]
fn a_macro_and_a_fn_pointer_static_are_read_as_opaque_items() {
    let tree = Tree::from_sources(
        &[(
            "m".into(),
            "macro_rules! wrap {\n    ($e:expr) => {\n        $e.seam_call(\"x\")\n    };\n}\n\
         static HOLD: fn(E) = |e| {\n    e.seam_call(\"x\");\n};\n\
         const NOTHING: u32 = 3;\n\
         macro_rules! quiet {\n    () => {};\n}\n"
                .into(),
        )],
        &[],
    );
    let names: HashSet<&str> = ["seam_call"].into_iter().collect();
    let mut found = tree.opaque_mentioning(&names);
    found.sort_unstable();
    assert_eq!(found, ["m::HOLD", "m::wrap"]);
}
