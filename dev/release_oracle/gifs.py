"""GIF currency: the instructional screencasts must show what THIS binary prints.

Two questions have answers (a `.gif`'s bytes change on every render, so "was it re-rendered" has none):

1. Does every command a tape shows still exist? A tape naming a removed subcommand or flag documents something that
   cannot be run; re-rendering would only record the error, so this is a FAIL.
2. Has the output surface of those commands (their `--help`) moved since the GIFs were rendered? It is compared with
   `docs/gifs/surface.lock.json`, captured at bless time. A moved surface is STALE: a ledger SKIP row (cause DESIGN)
   that begins with `NOTICE`, never a FAIL and never silent. GIFs are re-rendered at the release, where
   `release.py` refuses the tag while any is stale (`stale_refusal`).

Rendering needs vhs/ttyd/ffmpeg and a live stand, so it is not done here.

    python3 -m dev.release_oracle.gifs                  report the currency of every tape
    python3 -m dev.release_oracle.gifs --bless NAME...  record the surface of the tapes just re-rendered
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shlex
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from .core import Ledger, SkipCause, ROOT, have, rivet_bin, run

GIF_DIR = ROOT / "docs" / "gifs"
LOCK = GIF_DIR / "surface.lock.json"
RENDER = "python3 -m dev.pytools.render_gifs"
BLESS = "python3 -m dev.release_oracle.gifs --bless"
#: What a stale or unrecorded GIF's ledger line begins with; the Nightly Gate verdict lifts every line that does.
NOTICE = "gifs: NON-BLOCKING —"

_TYPE = re.compile(r'^\s*Type\s+(?:"([^"]*)"|`([^`]*)`)\s*$')


@dataclass(frozen=True)
class Tape:
    path: Path
    commands: tuple[str, ...]

    @property
    def gif(self) -> Path:
        return self.path.with_suffix(".gif")

    @property
    def name(self) -> str:
        return self.path.stem


@dataclass(frozen=True)
class Survey:
    """What the tapes, the lock and the binary say; `bad_lock` is set when the lock is not JSON."""

    tapes: tuple[Tape, ...]
    fresh: dict[str, str]
    lock: dict[str, str]
    stale: tuple[str, ...]
    broken: tuple[str, ...]
    unlocked: tuple[str, ...]
    bad_lock: bool = False


def read_tapes() -> list[Tape]:
    """Every tape under docs/gifs with the rivet commands its `Type` lines show."""
    tapes: list[Tape] = []
    for p in sorted(GIF_DIR.glob("*.tape")):
        cmds: list[str] = []
        for line in p.read_text().splitlines():
            m = _TYPE.match(line)
            if not m:
                continue
            cmd = (m.group(1) or m.group(2) or "").strip()
            if re.search(r"\brivet\b", cmd):
                cmds.append(cmd)
        tapes.append(Tape(p, tuple(cmds)))
    return tapes


def _help(binary: Path | None, *args: str):
    """`rivet <args>` run with `binary`, or the gate's own binary when None."""
    env = {"RIVET_BIN_OVERRIDE": str(binary)} if binary else None
    return run([str(binary or rivet_bin()), *args], timeout=60, env=env)


def _rivet_invocations(cmd: str) -> list[list[str]]:
    """The rivet argv lists inside one shell line, split on pipes and `&&`, env assignments dropped."""
    out: list[list[str]] = []
    for piece in re.split(r"\|\||&&|\||;", cmd):
        try:
            argv = shlex.split(piece.strip())
        except ValueError:
            continue
        argv = [a for a in argv if "=" not in a.split(" ")[0] or not re.match(r"^\w+=", a)]
        if argv and Path(argv[0]).name == "rivet":
            out.append(argv)
    return out


def _resolve(argv: list[str], binary: Path | None) -> tuple[str, str] | None:
    """(command path, help text) of the deepest subcommand `argv` names; the walk stops at the first token whose `--help` fails."""
    path: list[str] = []
    help_text = ""
    for tok in argv[1:]:
        if tok.startswith("-"):
            break
        probe = _help(binary, *path, tok, "--help")
        if not probe.ok:
            break
        path.append(tok)
        help_text = probe.stdout + probe.stderr
    if not path:
        return None
    return (" ".join(path), help_text)


def _surface_of(argv: list[str], binary: Path | None) -> tuple[str, str] | None:
    """(key, text) a viewer reads for this command: the resolved subcommand's `--help`."""
    r = _resolve(argv, binary)
    return None if r is None else (f"help:{r[0]}", r[1])


def _unknown_surface(argv: list[str], binary: Path | None) -> str | None:
    """Why this invocation is no longer valid (unknown subcommand or long flag), else None."""
    first = next((a for a in argv[1:] if not a.startswith("-")), None)
    r = _resolve(argv, binary)
    if r is None:
        return f"unknown subcommand `{first}`" if first else None
    path, help_text = r
    for a in argv[1:]:
        if not a.startswith("--"):
            continue
        flag = a.split("=", 1)[0]
        if flag not in help_text:
            return f"`{path}` no longer accepts `{flag}`"
    return None


def _fingerprint(tape: Tape, binary: Path | None) -> str:
    """A stable digest of every help text the tape's commands show."""
    h = hashlib.sha256()
    seen: list[str] = []
    for cmd in tape.commands:
        for argv in _rivet_invocations(cmd):
            s = _surface_of(argv, binary)
            if s is None:
                continue
            key, text = s
            if key not in seen:
                seen.append(key)
                h.update(key.encode())
                h.update(text.encode())
    return h.hexdigest()[:16]


def survey(binary: Path | None = None) -> Survey:
    """Compare every tape with the lock and the binary; the one reading both the gate stage and the release use."""
    tapes = tuple(read_tapes())
    lock: dict[str, str] = {}
    if LOCK.is_file():
        try:
            lock = json.loads(LOCK.read_text()).get("surfaces", {})
        except json.JSONDecodeError:
            return Survey(tapes, {}, {}, (), (), (), bad_lock=True)
    fresh: dict[str, str] = {}
    stale: list[str] = []
    broken: list[str] = []
    unlocked: list[str] = []
    for tape in tapes:
        fresh[tape.name] = _fingerprint(tape, binary)
        reasons = [r for cmd in tape.commands for argv in _rivet_invocations(cmd) if (r := _unknown_surface(argv, binary))]
        if reasons:
            broken.append(f"{tape.name}({'; '.join(sorted(set(reasons)))})")
        elif not tape.gif.is_file():
            broken.append(f"{tape.name}(no rendered .gif)")
        elif tape.name not in lock:
            unlocked.append(tape.name)
        elif lock[tape.name] != fresh[tape.name]:
            stale.append(tape.name)
    return Survey(tapes, fresh, lock, tuple(stale), tuple(broken), tuple(unlocked))


def rerender_command(names: Sequence[str]) -> str:
    """The exact commands that bring the named tapes current."""
    n = " ".join(names)
    return f"{RENDER} {n} && {BLESS} {n}"


def not_current(s: Survey) -> list[str]:
    """The tapes whose GIF does not show this binary: stale, then unrecorded."""
    return [*s.stale, *s.unlocked]


def _write_lock(merged: dict[str, str]) -> None:
    LOCK.write_text(json.dumps({
        "_comment": "Surface digests captured when the GIFs were last rendered. A digest that no longer matches means the "
                    "recording and the binary have diverged: re-render that tape, then re-bless it BY NAME.",
        "surfaces": merged,
    }, indent=2, sort_keys=True) + "\n")


def verify_gif_currency(led: Ledger, *, bless: bool | Sequence[str] = False, binary: Path | None = None) -> None:
    """The gate stage: broken tapes FAIL, stale or unrecorded GIFs are a visible non-blocking SKIP row; `bless` records the surface of the named tapes (True: all)."""
    led.phase("Instructional GIFs — do they still show what this binary prints?")
    if not GIF_DIR.is_dir():
        led.skipped("gifs", "-", "currency", "-", "gifs: docs/gifs absent", "no dir", cause=SkipCause.ENV)
        return
    s = survey(binary)
    if not s.tapes:
        led.skipped("gifs", "-", "currency", "-", "gifs: no tapes found", "no tapes", cause=SkipCause.ENV)
        return
    if s.bad_lock:
        led.failed("gifs", "-", "lock", "-", f"gifs: {LOCK.name} is not valid JSON", "bad lock")
        return

    if bless:
        named = sorted(s.fresh) if bless is True else sorted(set(bless))
        unknown = [n for n in named if n not in s.fresh]
        if unknown:
            led.failed("gifs", "-", "bless", "-", f"gifs: no such tape(s): {', '.join(unknown)}", "unknown tape")
            return
        _write_lock({**s.lock, **{n: s.fresh[n] for n in named}})
        led.passed("gifs", "-", "currency", "-",
                   f"gifs: blessed {len(named)} tape surface(s) into {LOCK.name} ({', '.join(named)})", f"blessed {len(named)}")
        return

    if s.broken:
        led.failed("gifs", "-", "surface", "-",
                   f"gifs: {len(s.broken)} tape(s) show commands this binary rejects — "
                   f"re-rendering will NOT fix these, the tapes must change: {', '.join(s.broken)}",
                   f"{len(s.broken)} broken")
    behind = not_current(s)
    if behind:
        led.skipped("gifs", "-", "currency", "-",
                    f"{NOTICE} {len(s.stale)} GIF(s) STALE ({', '.join(s.stale) or '-'}), {len(s.unlocked)} with no recorded "
                    f"surface ({', '.join(s.unlocked) or '-'}); the release refuses the tag until they are re-rendered: "
                    f"{rerender_command(behind)}",
                    f"{len(behind)} not current", cause=SkipCause.DESIGN)
    if not s.broken and not behind:
        led.passed("gifs", "-", "currency", "-",
                   f"gifs: all {len(s.tapes)} tapes' commands exist and their output surface matches what was rendered",
                   f"{len(s.tapes)} current")
    if not have("vhs"):
        led.skip("gifs: `vhs` not on PATH — a stale GIF cannot be re-rendered here (brew install vhs ttyd ffmpeg)")


def stale_refusal(binary: Path | None, s: Survey | None = None) -> tuple[str, str] | None:
    """(why, hint) a tag is refused on this binary's GIF currency, or None: a broken tape, a stale or unrecorded GIF, or a binary that cannot be read."""
    if binary is not None and not binary.is_file():
        return f"no release binary at {binary}, so the GIFs' currency cannot be read", "build it: cargo build --release --bin rivet"
    s = s or survey(binary)
    if s.bad_lock:
        return f"{LOCK.name} is not valid JSON", "restore docs/gifs/surface.lock.json from git"
    if s.broken:
        return (f"{len(s.broken)} GIF tape(s) show commands this binary rejects: {', '.join(s.broken)}",
                "edit the tapes under docs/gifs, then render and bless them")
    behind = not_current(s)
    if behind:
        return (f"{len(behind)} GIF(s) do not show this binary: {', '.join(behind)}",
                f"re-render and bless them in a PR before the tag: {rerender_command(behind)}")
    return None


def main(argv: list[str] | None = None) -> int:
    """Print the currency of every tape; with `--bless NAME...` record the surface of the tapes just re-rendered."""
    ap = argparse.ArgumentParser(prog="gifs", description=__doc__.splitlines()[0])
    ap.add_argument("--bless", nargs="+", metavar="NAME", help="tapes to record as just re-rendered")
    ns = ap.parse_args(argv)
    led = Ledger()
    verify_gif_currency(led, bless=ns.bless or False)
    return 1 if led.red else 0


def self_test() -> None:
    """A fake binary and a scratch tape dir: a moved surface is a DESIGN SKIP that is never red, a rejected command is a FAIL, a bless makes it current, and the release refuses until then."""
    import contextlib
    import io
    import tempfile

    global GIF_DIR, LOCK
    saved = GIF_DIR, LOCK
    with tempfile.TemporaryDirectory() as d:
        GIF_DIR, LOCK = Path(d) / "gifs", Path(d) / "gifs" / "surface.lock.json"
        GIF_DIR.mkdir()
        fake = Path(d) / "rivet"

        def binary(flags: str) -> None:
            fake.write_text(f"#!{sys.executable}\nimport sys\nif sys.argv[1:] == ['init', '--help']:\n    print('init usage {flags}')\nelse:\n    sys.exit(2)\n")
            fake.chmod(0o755)

        def tape(name: str, line: str) -> None:
            (GIF_DIR / f"{name}.tape").write_text(f'Type "{line}"\n')
            (GIF_DIR / f"{name}.gif").write_bytes(b"GIF89a")

        def stage(**kw) -> tuple[Ledger, str]:
            led, out = Ledger(colour=False), io.StringIO()
            with contextlib.redirect_stdout(out):
                verify_gif_currency(led, binary=fake, **kw)
            return led, out.getvalue()

        def status(led: Ledger) -> list[str]:
            return [c.status.value for c in led.cells]

        try:
            binary("--discover")
            tape("a", "rivet init --discover")
            tape("b", "rivet init --discover")
            led, said = stage()
            assert status(led) == ["SKIP"] and said.count(NOTICE) == 1 and "no recorded surface" in said, said
            assert "a, b" in stale_refusal(fake)[0], stale_refusal(fake)
            led, said = stage(bless=["a", "b"])
            assert status(led) == ["PASS"], said
            led, said = stage()
            assert status(led) == ["PASS"] and stale_refusal(fake) is None, said
            binary("--discover --new-flag")
            led, said = stage()
            assert (led.cells[0].status.value, led.cells[0].cause) == ("SKIP", SkipCause.DESIGN) and not led.red, said
            assert said.count(NOTICE) == 1 and "2 GIF(s) STALE (a, b)" in said and f"{RENDER} a b && {BLESS} a b" in said, said
            assert led.verdict("release-oracle-full") == "RELEASE-READY", "a stale GIF must not make the gate red or ungraded"
            why, hint = stale_refusal(fake)
            assert "a, b" in why and f"{RENDER} a b && {BLESS} a b" in hint, (why, hint)
            stage(bless=["a"])
            assert survey(fake).stale == ("b",), survey(fake)
            assert stage(bless=["missing"])[0].red, "an unknown tape name is a FAIL"
            tape("c", "rivet init --no-such-flag")
            led, said = stage()
            assert led.red and "no longer accepts `--no-such-flag`" in said and "reject" in stale_refusal(fake)[0], said
            for ext in ("tape", "gif"):
                (GIF_DIR / f"c.{ext}").unlink()
            LOCK.write_text("{")
            led, said = stage()
            assert led.red and "not valid JSON" in said and stale_refusal(fake)[0].endswith("not valid JSON"), said
        finally:
            GIF_DIR, LOCK = saved
    assert stale_refusal(Path("/no/such/rivet"))[1].startswith("build it")
    print("self-test ok: a stale or unrecorded GIF is a visible non-blocking SKIP row naming the commands, a rejected command is a FAIL, "
          "a bless makes a tape current, and the release refuses while one is not")


if __name__ == "__main__":
    sys.exit(main())
