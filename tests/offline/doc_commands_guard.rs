//! Every `rivet ...` command and every whole config a user page shows parses as the binary parses it (ADR-0043 H15).

use std::path::PathBuf;
use std::sync::LazyLock;

use clap::error::{ContextKind, ContextValue, ErrorKind};
use regex::Regex;

use crate::journey_registry::{Parsed, Refused, parse};

/// The `docs/SUMMARY.md` heading the user pages end at.
const FIRST_INTERNAL_SECTION: &str = "# Evidence & quality";

/// The values tried in turn for a placeholder whose argument lists no possible values.
const PLACEHOLDER_VALUES: &[&str] = &["1", "key=value", "2026-01-01"];

/// The values of the cheat sheet's `{{NAME}}` placeholders inside a config.
const CONFIG_PLACEHOLDERS: &[(&str, &str)] = &[
    ("{{SOURCE_TYPE}}", "postgres"),
    ("{{TLS}}", "disable"),
    ("{{NAME}}", "orders"),
    ("{{TABLE}}", "orders"),
    ("{{CKPT_DIR}}", "./cdc"),
    ("{{CDC_PARAM}}", "slot: rivet_orders"),
    ("{{DEST}}", "{ type: local, path: ./output }"),
    ("{{CDC_DEST}}", "{ type: local, path: ./output }"),
];

static YAML_BLOCK: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?ms)^ *```ya?ml[^\n]*\n(.*?)^ *```").expect("regex"));
static PLACEHOLDER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\{\{[A-Z_]+\}\}(?:\{\{[A-Z_]+\}\})*|<[^<>|]*[^<>|\s]>").expect("regex")
});
static ALTERNATIVES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"<([^<>|]+)\|[^<>]*>|\(([^()|]+)\|[^()]*\)").expect("regex"));
static SUBSTITUTION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\(([^()]*)\)").expect("regex"));
static COMMAND: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(?:\$ )?(?:[A-Z_][A-Z0-9_]*=\S+ +)*(?:\S*/)?(rivet +(?:[-\[<({]|[a-z-]+(?:\s|$)).*)$",
    )
    .expect("regex")
});
static VALUE_WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Z][A-Z0-9_]*(?:-[A-Z]+)*$").expect("regex"));
static CODE_SPAN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"`(rivet\s+[a-z][^`]*)`").expect("regex"));

/// One command as a page shows it; a `whole` one is a line to run, not a name in a sentence or a `<COMMAND>` synopsis.
#[derive(Debug)]
struct DocCommand {
    line: usize,
    text: String,
    whole: bool,
}

/// The user pages: the `docs/SUMMARY.md` links above `FIRST_INTERNAL_SECTION`, repo-relative.
pub fn user_pages() -> Vec<String> {
    let summary = read("docs/SUMMARY.md");
    let (user, _) = summary
        .split_once(&format!("\n{FIRST_INTERNAL_SECTION}\n"))
        .unwrap_or_else(|| panic!("docs/SUMMARY.md has no `{FIRST_INTERNAL_SECTION}` heading"));
    let link = Regex::new(r"\]\(([^)]+\.md)\)").expect("regex");
    link.captures_iter(user)
        .map(|c| format!("docs/{}", &c[1]))
        .collect()
}

/// The text of a repo-relative file.
fn read(rel: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {rel}: {e}"))
}

/// The commands `line` runs: its unquoted `&&`, `;`, `|` and `>` parts that call `rivet`, a path or variables before it and comments dropped.
fn shell_commands(line: &str) -> Vec<String> {
    let mut parts = vec![String::new()];
    let mut quote = None;
    let mut last = ' ';
    for c in line.chars() {
        let part = parts.last_mut().expect("never empty");
        match (quote, c) {
            (Some(q), _) => {
                part.push(c);
                quote = (q != c).then_some(q);
            }
            (None, '"' | '\'') => {
                part.push(c);
                quote = Some(c);
            }
            (None, '#') if last.is_whitespace() => break,
            (None, '>') => {
                let kept = part.trim_end_matches(" 2").len();
                part.truncate(kept);
                parts.push(String::new());
            }
            (None, '&' | ';' | '|') => parts.push(String::new()),
            (None, _) => part.push(c),
        }
        last = c;
    }
    parts
        .into_iter()
        .filter_map(|p| COMMAND.captures(p.trim()).map(|c| c[1].to_string()))
        .collect()
}

/// `text` with every `<a|b>` choice as its first branch and every placeholder as a numbered token.
fn placeholders_numbered(text: &str) -> String {
    let mut n = 0;
    let mut number = |_: &regex::Captures<'_>| {
        n += 1;
        format!("placeholder{n}x")
    };
    let first = PLACEHOLDER.replace_all(text, &mut number).into_owned();
    let chosen = ALTERNATIVES.replace_all(&first, "$1$2").into_owned();
    PLACEHOLDER.replace_all(&chosen, &mut number).into_owned()
}

/// The commands of a page, fenced lines joined with their `\` continuations and the `[..]` lines of a synopsis.
fn commands_on(page: &str) -> Vec<DocCommand> {
    let mut out = Vec::new();
    let mut fenced = false;
    let mut lines = page.lines().enumerate().peekable();
    while let Some((i, raw)) = lines.next() {
        let trimmed = raw.trim();
        if trimmed.starts_with("```") {
            fenced = !fenced;
            continue;
        }
        let mut add = |below: usize, text: &str, whole: bool| {
            let synopsis = text.contains("COMMAND]") || text.contains("COMMAND>");
            let nested: Vec<&str> = SUBSTITUTION
                .captures_iter(text)
                .filter_map(|c| c.get(1).map(|m| m.as_str()))
                .collect();
            let outer = SUBSTITUTION.replace_all(text, "<OUTPUT>");
            let open = outer.replace("[COMMAND]", "").replace("<COMMAND>", "");
            for line in std::iter::once(open.as_str()).chain(nested) {
                let shell = placeholders_numbered(line);
                out.extend(shell_commands(&shell).into_iter().map(|text| DocCommand {
                    line: i + 1 + below,
                    text,
                    whole: whole && !synopsis,
                }));
            }
        };
        if !fenced {
            let mut paragraph = raw.to_string();
            while let Some((_, next)) = lines
                .next_if(|(_, next)| !next.trim().is_empty() && !next.trim().starts_with("```"))
            {
                paragraph = format!("{paragraph}\n{next}");
            }
            for span in CODE_SPAN.captures_iter(&paragraph) {
                let before = &paragraph[..span.get(0).map_or(0, |m| m.start())];
                add(
                    before.matches('\n').count(),
                    &span[1].replace('\n', " "),
                    false,
                );
            }
            continue;
        }
        let mut whole = trimmed.to_string();
        while let Some((_, next)) =
            lines.next_if(|(_, next)| whole.ends_with('\\') || next.trim().starts_with("[-"))
        {
            whole = format!("{} {}", whole.trim_end_matches('\\'), next.trim());
        }
        add(0, &whole, true);
    }
    out
}

/// The argv of a shown command: `[OPTIONS]` dropped, a `[..]` group kept, an upper-case word and a flag's `...` a placeholder, other ellipses dropped.
fn argv(text: &str) -> Vec<String> {
    let open = text
        .replace("[OPTIONS]", "")
        .replace('…', "...")
        .replace(['[', ']'], "");
    let words = shlex::split(&open).unwrap_or_else(|| panic!("`{text}` is no shell line"));
    let mut out: Vec<String> = Vec::new();
    for (i, word) in words.into_iter().enumerate() {
        let after_flag = out.last().is_some_and(|w| w.starts_with("--"));
        if VALUE_WORD.is_match(&word) || (word == "..." && after_flag) {
            out.push(format!("placeholder0{i}x"));
        } else if word != "..." {
            out.push(word.trim_end_matches("...").to_string());
        }
    }
    out
}

/// The string clap reports under `kind`.
fn context(e: &clap::Error, kind: ContextKind) -> Option<&str> {
    if let ContextValue::String(s) = e.get(kind)? {
        Some(s)
    } else {
        None
    }
}

/// Parses a shown command, each placeholder taking the first value its own argument accepts.
fn parse_shown(cmd: &DocCommand) -> Result<Option<Parsed>, String> {
    let shown = argv(&cmd.text);
    let mut argv = shown.clone();
    let mut tried = vec![0; argv.len()];
    loop {
        let e = match parse(&argv) {
            Ok(parsed) => return Ok(Some(parsed)),
            Err(Refused::CrossFlag(e)) => return Err(e),
            Err(Refused::Clap(e)) => e,
        };
        if matches!(e.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) {
            return Ok(None);
        }
        let bad = context(&e, ContextKind::InvalidValue).unwrap_or_default();
        let slot = argv.iter().enumerate().position(|(i, word)| {
            shown[i].contains("placeholder") && !bad.is_empty() && word.ends_with(bad)
        });
        if let Some(at) = slot {
            let next = match e.get(ContextKind::ValidValue) {
                Some(ContextValue::Strings(all)) => all.get(tried[at]).cloned(),
                _ => PLACEHOLDER_VALUES.get(tried[at]).map(|v| (*v).to_string()),
            };
            if let Some(value) = next {
                argv[at] = value;
                tried[at] += 1;
                continue;
            }
        }
        return if !cmd.whole && names_only(&e, bad) {
            Ok(None)
        } else {
            Err(e.to_string())
        };
    }
}

/// Whether clap stopped only because a sentence names the command without the rest of its arguments.
fn names_only(e: &clap::Error, bad: &str) -> bool {
    let incomplete = [
        ErrorKind::MissingRequiredArgument,
        ErrorKind::MissingSubcommand,
        ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand,
    ];
    incomplete.contains(&e.kind()) || (e.kind() == ErrorKind::InvalidValue && bad.is_empty())
}

/// `page:line: command: clap's error` for every command of `page` that does not parse.
fn problems(rel: &str, page: &str) -> Vec<String> {
    commands_on(page)
        .iter()
        .filter_map(|c| {
            let e = parse_shown(c).err()?;
            let first = e.lines().find(|l| !l.trim().is_empty()).unwrap_or(&e);
            Some(format!("{rel}:{}: `{}`: {first}", c.line, c.text))
        })
        .collect()
}

/// Every command of the repo-relative page that parses whole.
pub fn parsed_commands_of(rel: &str) -> Vec<Parsed> {
    commands_on(&read(rel))
        .iter()
        .filter_map(|c| parse_shown(c).ok().flatten())
        .collect()
}

#[test]
fn every_command_of_a_user_page_parses() {
    let mut bad = Vec::new();
    let mut seen = 0;
    for rel in user_pages() {
        let page = read(&rel);
        seen += commands_on(&page).len();
        bad.extend(problems(&rel, &page));
    }
    assert!(
        seen > 0,
        "no page shows a command: the reader reads nothing"
    );
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "of {seen} documented commands these do not parse; fix the page"
    );
}

/// The pages at the root of the repository (`README.md`, `SECURITY.md`, ...), repo-relative.
fn root_pages() -> Vec<String> {
    let root = std::fs::read_dir(env!("CARGO_MANIFEST_DIR")).expect("repository root");
    root.filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| name.ends_with(".md"))
        .collect()
}

/// The YAML blocks of `page` that hold a whole config (`source:` and `exports:`), each with its line.
fn configs_on(page: &str) -> Vec<(usize, String)> {
    YAML_BLOCK
        .captures_iter(page)
        .filter_map(|c| {
            let body = c.get(1)?;
            let text = unindented(body.as_str());
            let has = |key: &str| text.lines().any(|l| l.starts_with(key));
            (has("source:") && has("exports:"))
                .then(|| (page[..body.start()].matches('\n').count() + 1, text))
        })
        .collect()
}

/// `block` without the indentation its first line has.
fn unindented(block: &str) -> String {
    let margin = block.len() - block.trim_start_matches(' ').len();
    let cut = |l: &str| l.get(margin..).unwrap_or_default().to_string();
    block.lines().map(cut).collect::<Vec<_>>().join("\n")
}

/// `page:line: the config's error` for every whole config of `page` the binary refuses.
fn config_problems(rel: &str, page: &str) -> Vec<String> {
    configs_on(page)
        .into_iter()
        .filter_map(|(line, text)| {
            let filled = CONFIG_PLACEHOLDERS
                .iter()
                .fold(text, |t, (name, value)| t.replace(name, value));
            let e = rivet_config::facade::config::Config::from_yaml(&filled).err()?;
            Some(format!("{rel}:{line}: {e:#}"))
        })
        .collect()
}

#[test]
fn every_whole_config_of_a_user_page_is_accepted() {
    let mut bad = Vec::new();
    let mut seen = 0;
    for rel in user_pages().into_iter().chain(root_pages()) {
        let page = read(&rel);
        seen += configs_on(&page).len();
        bad.extend(config_problems(&rel, &page));
    }
    assert!(seen > 0, "no page shows a config: the reader reads nothing");
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "of {seen} documented configs these are refused; fix the page"
    );
}

#[test]
fn a_refused_config_is_named_with_its_page_and_line() {
    let export = "  - name: orders\n    table: orders\n    destination: {{DEST}}\n";
    let config = format!("source: {{ type: postgres, url_env: U }}\nexports:\n{export}");
    let page =
        format!("Text.\n\n```yaml\n{config}    format: parquet\n```\n\n```yaml\n{config}```\n");
    let found = config_problems("page.md", &page);
    assert!(
        found.len() == 1
            && found[0].starts_with("page.md:13: ")
            && found[0].contains("missing field `format`"),
        "{found:?}"
    );
}

/// The problems of a page holding `text`.
fn problems_of(text: &str) -> Vec<String> {
    problems("page.md", text)
}

#[test]
fn a_wrong_command_is_named_with_its_page_and_line() {
    let fenced =
        problems_of("Text.\n\n```sh\nrivet run -c a.yaml\nrivet apply --plan x.json\n```\n");
    assert_eq!(fenced.len(), 1, "{fenced:?}");
    assert!(
        fenced[0].starts_with("page.md:5: ") && fenced[0].contains("unexpected argument '--plan'"),
        "{fenced:?}"
    );
    let wrapped = problems_of("One line, then `rivet load\n--target bigquery` in a sentence.\n");
    assert!(
        wrapped.len() == 1 && wrapped[0].starts_with("page.md:1: "),
        "{wrapped:?}"
    );
}

#[test]
fn a_fenced_command_is_whole_and_a_named_one_may_lack_its_arguments() {
    assert_eq!(problems_of("```\nrivet run --resume\n```\n").len(), 1);
    assert!(problems_of("Use `rivet run --resume` or `rivet metrics --last N`.\n").is_empty());
    assert_eq!(problems_of("Use `rivet metrics --last many`.\n").len(), 1);
    assert!(problems_of("```\nrivet run -c a.yaml --lock-wait <S> -p <P>\n```\n").is_empty());
}

#[test]
fn the_shell_around_a_command_is_not_part_of_it() {
    let page = "```\nrivet plan -c a.yaml --format json -o p.json && rivet applies p.json\n\
                rivet state loads -c <config> --last 10 | sort -u > out.txt   # a comment\n\
                rivet validate -c a.yaml --prefix \"$(rivet validates -c a.yaml)\"\n```\n";
    let found = problems_of(page);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(
        found[0].contains("'applies'") && found[1].contains("'validates'"),
        "{found:?}"
    );
}

#[test]
fn a_path_a_variable_or_a_line_break_before_the_command_does_not_hide_it() {
    let page = "```\nRUST_LOG=info rivet runs -c a.yaml\n../target/release/rivet runs -c a.yaml\n\
                export A=1; rivet runs -c a.yaml\nrivet doctor: verifying auth\n```\n\nUse `rivet\nruns` here.\n";
    assert_eq!(problems_of(page).len(), 4, "{:?}", problems_of(page));
}

#[test]
fn a_flag_pair_the_binary_refuses_after_clap_is_a_problem() {
    let found = problems_of("Use `rivet plan -c a.yaml -o plan.json`.\n");
    assert!(
        found.len() == 1 && found[0].contains("--output requires --format json"),
        "{found:?}"
    );
}
