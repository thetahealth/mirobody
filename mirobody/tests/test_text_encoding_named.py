"""Every text file the package reads or writes names its encoding.

Without one, Python uses the locale's code page: cp936 on a Chinese Windows,
where a UTF-8 file read that way raised UnicodeDecodeError in 75 tests and a
prompt template with one Chinese sentence was replaced by its own path
(Windows verification, 2026-12-09). Linux and macOS default to UTF-8, so no
run there shows the difference; this reads the source instead.

It covers `mirobody/`, the package and the tests that ship with it. `tests/`
and `benchmarks/` were fixed in the same change but are not scanned: a
maintainer's checkout holds gitignored files there that this cannot judge.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1]

# A Path.open mode, as opposed to a zip member's name like "data.csv". A
# bare `.open()` is not judged: a connection pool opens that way too.
_TEXT_MODE = re.compile(r"[rwax]\+?t?|[rwax]t\+")
_BINARY_MODULES = {"tarfile", "zipfile", "gzip", "bz2", "lzma", "os", "io", "webbrowser"}
_SUBPROCESS = {"run", "check_output", "Popen", "call", "check_call"}


def _literal(node: ast.expr | None) -> object:
    return node.value if isinstance(node, ast.Constant) else None


def _unnamed(call: ast.Call) -> str | None:
    """What the call reads or writes in the locale's encoding, or None."""
    kw = {k.arg: k.value for k in call.keywords if k.arg}
    if "encoding" in kw or any(k.arg is None for k in call.keywords):
        return None
    func = call.func
    name = func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""
    if name == "read_text" and not call.args:
        return "read_text()"
    if name == "write_text" and len(call.args) == 1:
        return "write_text()"
    if isinstance(func, ast.Name) and name == "open" and len(call.args) < 4:
        mode = _literal(call.args[1] if len(call.args) > 1 else kw.get("mode"))
        if mode is None and "mode" not in kw and len(call.args) < 2 or isinstance(mode, str) and "b" not in mode:
            return "open()"
    if isinstance(func, ast.Attribute) and name == "open" and not (
            isinstance(func.value, ast.Name) and func.value.id in _BINARY_MODULES):
        mode = _literal(call.args[0] if call.args else kw.get("mode"))
        if isinstance(mode, str) and _TEXT_MODE.fullmatch(mode):
            return ".open() in text mode"
    if name in _SUBPROCESS and True in (_literal(kw.get("text")), _literal(kw.get("universal_newlines"))):
        return f"{name}(text=True)"
    return None


def test_every_text_read_and_write_names_its_encoding():
    found = []
    for path in sorted(PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and (what := _unnamed(node)):
                found.append(f"{path.relative_to(PACKAGE.parent)}:{node.lineno}: {what}")
    assert not found, 'name the encoding (encoding="utf-8" for our own files):\n' + "\n".join(found)


def test_the_scan_sees_what_it_is_for():
    calls = {
        'p.read_text()': "read_text()",
        'p.write_text("x")': "write_text()",
        'open(p)': "open()",
        'open(p, "w")': "open()",
        'p.open("r")': ".open() in text mode",
        'pool.open()': None,
        'tarfile.open(fileobj=f, mode="w")': None,
        'p.open("w", newline="")': ".open() in text mode",
        'subprocess.run(["x"], text=True)': "run(text=True)",
        'p.read_text(encoding="utf-8")': None,
        'open(p, "rb")': None,
        'open(p, mode)': None,
        'zf.open("data.csv")': None,
        'subprocess.run(["x"], capture_output=True, encoding="utf-8")': None,
    }
    for source, expected in calls.items():
        assert _unnamed(ast.parse(source, mode="eval").body) == expected, source
