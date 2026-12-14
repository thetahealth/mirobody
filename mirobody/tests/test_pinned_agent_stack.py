"""The agent stack is installed at one set of versions everywhere.

langchain-openai, langchain-anthropic and deepagents decide what reaches a
provider's wire, and a minor release changes it quietly: langchain-openai
drops `cache_control` from tool and assistant blocks, which
`UniversalPromptCachingMiddleware` has to know. Before 2026-12-14 the image,
CI and a source install each resolved whatever was newest that day, so the
versions the suite passed on were not the versions that shipped. These tests
hold `docker/constraints.txt` as the one place they are chosen.
"""

import re
import tomllib
from pathlib import Path

import pytest
from packaging.requirements import Requirement
from packaging.version import Version

ROOT = Path(__file__).resolve().parents[2]
CONSTRAINTS = ROOT / "docker" / "constraints.txt"

#: The packages that build or send a model request.
AGENT_STACK = (
    "anthropic", "deepagents", "google-genai", "httpx", "httpx2", "langchain", "langchain-anthropic",
    "langchain-core", "langchain-google-genai", "langchain-openai", "langgraph", "langgraph-checkpoint",
    "langgraph-checkpoint-postgres", "langgraph-prebuilt", "langgraph-sdk", "openai",
)

#: Every file that installs the `[app]` extra, and the line that does it.
APP_INSTALLS = {
    "Dockerfile": r"--constraint docker/constraints\.txt '\.\[app\]'",
    "requirements.txt": r"^-c docker/constraints\.txt$",
    "scripts/install_native.sh": r"pip install[^\n]*\.\[app\][^\n]*-c docker/constraints\.txt",
    ".github/workflows/test-build.yml": r"pip install -e '\.\[app,test\]' -c docker/constraints\.txt",
    ".github/workflows/pypi-release.yml": r"pip install -e '\.\[app,test\]' -c docker/constraints\.txt",
}

#: Where a reader is told how to install from a clone. The CHANGELOG and the
#: benchmark result files record what was run on their day and are not read.
INSTALL_DOCS = (
    *sorted(ROOT.glob("*.md")), *sorted((ROOT / "docs").rglob("*.md")),
    ROOT / "benchmarks" / "windows" / "RUNBOOK.md",
)

pytestmark = pytest.mark.skipif(not CONSTRAINTS.is_file(), reason="needs a source checkout")


def _pins() -> dict[str, str]:
    pins = {}
    for line in CONSTRAINTS.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            name, _, version = line.partition("==")
            pins[name.strip().lower()] = version.strip()
    return pins


def test_every_package_of_the_agent_stack_is_pinned_exactly():
    pins = _pins()
    loose = [name for name in AGENT_STACK if not re.fullmatch(r"\d+(\.\d+)+", pins.get(name, ""))]
    assert not loose, f"not pinned with == in docker/constraints.txt: {loose}"


@pytest.mark.parametrize("path", sorted(APP_INSTALLS))
def test_every_app_install_reads_the_pins(path):
    text = (ROOT / path).read_text(encoding="utf-8")
    assert re.search(APP_INSTALLS[path], text, re.MULTILINE), f"{path} installs [app] without docker/constraints.txt"


def test_every_documented_source_install_reads_the_pins():
    """A command copied from the docs installs what CI tested. The three
    editions of docs/python-analysis.md and the Windows runbook kept the bare
    command when the other install paths moved to the pins."""
    bare = [
        f"{path.relative_to(ROOT).as_posix()}:{number}"
        for path in INSTALL_DOCS if path.is_file() and path.name != "CHANGELOG.md"
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if re.match(r"\s*(uv )?pip install -e '\.\[app", line) and "-c docker/constraints.txt" not in line
    ]
    assert not bare, f"installs [app] from a clone without docker/constraints.txt: {bare}"


def test_no_pin_is_below_the_range_pyproject_declares():
    """The pins are the versions the suite runs on and the ranges are what a
    library install may resolve, so a pin outside its range means the range
    was never run. The ranges had also drifted the other way: with
    `deepagents>=0.7.19` an install could hold langchain-anthropic 1.7.4,
    which raised on a relay's usage that the pinned 1.9.1 reads."""
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["optional-dependencies"]
    pins = _pins()
    outside = [
        f"{requirement.name}=={pins[requirement.name.lower()]} is outside {requirement.specifier}"
        for requirement in (Requirement(line) for lines in extras.values() for line in lines)
        if requirement.name.lower() in pins and not requirement.specifier.contains(Version(pins[requirement.name.lower()]))
    ]
    assert not outside, outside
