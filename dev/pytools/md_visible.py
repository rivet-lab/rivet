"""What a Markdown renderer shows of a text, and the lines of a PR body that are the author's own."""

from __future__ import annotations

import re

FENCE_OPEN = re.compile(r"^ {0,3}(`{3,}|~{3,})")
CODE_OR_HIDDEN = re.compile(r"`[^`\n]*`|<!--|<\?|<!\[CDATA\[|<![A-Za-z]")
HIDDEN_END = {"<!--": "-->", "<?": "?>", "<![CDATA[": "]]>"}
HTML_TAG_TEXT = re.compile(r"</?[A-Za-z][^<>]*>")
RAW_OPEN = re.compile(r"^ {0,3}<(script|pre|style|textarea)(?:[\s>]|$)", re.I)
RAW_CLOSE = re.compile(r"</(?:script|pre|style|textarea)>", re.I)
BLOCK_TAGS = (
    "address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup|dd|details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset|"
    "h1|h2|h3|h4|h5|h6|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|noframes|ol|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|thead|title|tr|track|ul"
)
BLOCK_OPEN = re.compile(rf"^ {{0,3}}</?(?:{BLOCK_TAGS})(?:[\s>]|/>|$)", re.I)
LONE_TAG = re.compile(r"""^ {0,3}(?:<[A-Za-z][A-Za-z0-9-]*(?:\s+[A-Za-z_:][\w.:-]*(?:\s*=\s*(?:[^\s"'=<>`]+|'[^']*'|"[^"]*"))?)*\s*/?>|</[A-Za-z][A-Za-z0-9-]*\s*>)\s*$""")
HTML_TAG = re.compile(r"<(?P<close>/?)(?P<name>[A-Za-z][A-Za-z0-9-]*)(?:\s[^<>]*?)?(?P<self>/?)>")
HTML_ELEMENTS = frozenset(
    "a abbr address article aside audio b bdi bdo blockquote body button canvas caption center cite code colgroup data datalist dd del details dfn dialog dir div dl dt em fieldset "
    "figcaption figure font footer form frame frameset h1 h2 h3 h4 h5 h6 head header hgroup html i iframe ins kbd label legend li main map mark menu meter nav noscript object ol "
    "optgroup option output p picture pre progress q rp rt ruby s samp script search section select slot small span strike strong style sub summary sup table tbody td template "
    "textarea tfoot th thead time title tr tt u ul var video xmp".split()
)
HTML_VOID = frozenset({"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"})


def visible(text: str) -> str:
    """The text a renderer shows: fences, raw HTML blocks and HTML that renders as nothing are dropped."""
    kept: list[str] = []
    mark: str | None = None
    end: str | None = None
    raw = block = False
    prev_blank = True
    for line in text.splitlines():
        blank, was_blank, prev_blank = not line.strip(), prev_blank, not line.strip()
        if raw:
            raw = RAW_CLOSE.search(line) is None
            continue
        if block:
            if not blank:
                kept.append("".join(HTML_TAG_TEXT.findall(line)))
                continue
            block = False
        if mark is None and end is None and RAW_OPEN.match(line):
            raw = RAW_CLOSE.search(line) is None
            continue
        if mark is None and end is None and (BLOCK_OPEN.match(line) or (was_blank and LONE_TAG.match(line))):
            block = True
            kept.append("".join(HTML_TAG_TEXT.findall(line)))
            continue
        if mark is not None:
            if re.match(rf"^ {{0,3}}{re.escape(mark[0])}{{{len(mark)},}}\s*$", line):
                mark = None
            continue
        if end is None and (m := FENCE_OPEN.match(line)) and not (m.group(1)[0] == "`" and "`" in line[m.end():]):
            mark = m.group(1)
            continue
        out, at = [], 0
        while at <= len(line):
            if end is not None:
                stop = line.find(end, at)
                if stop < 0:
                    break
                end, at = None, stop + len(end)
                continue
            m = CODE_OR_HIDDEN.search(line, at)
            if m is None or m.group(0).startswith("`"):
                out.append(line[at:] if m is None else line[at : m.end()])
                if m is None:
                    break
                at = m.end()
                continue
            out.append(line[at : m.start()])
            end, at = HIDDEN_END.get(m.group(0), ">"), m.end()
        kept.append("".join(out))
    return "\n".join(kept)


def declared_lines(body: str) -> list[str]:
    """The lines of a PR body that start a top-level paragraph a reader sees."""
    text = visible(body)
    masked = re.sub(r"`[^`\n]*`", lambda m: " " * len(m.group()), text)
    tags = list(HTML_TAG.finditer(masked))
    out: list[str] = []
    open_tags: list[str] = []
    starts, at, seen = True, 0, 0
    for line in text.splitlines(keepends=True):
        if starts and not open_tags and line[:1] not in (" ", "\t", ">"):
            out.append(line.rstrip())
        while seen < len(tags) and tags[seen].start() < at + len(line):
            m = tags[seen]
            seen += 1
            name = m.group("name").lower()
            if m.group("self") or name in HTML_VOID or name not in HTML_ELEMENTS:
                continue
            if not m.group("close"):
                open_tags.append(name)
            elif name in open_tags:
                del open_tags[open_tags.index(name):]
        starts = not line.strip() or line.startswith("#")
        at += len(line)
    return out
