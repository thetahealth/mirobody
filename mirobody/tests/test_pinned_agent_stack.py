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
from pathlib import Path

import pytest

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
