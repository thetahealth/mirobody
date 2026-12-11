"""`mirobody init`: the stack it writes, the .env it never touches, and the
three files that must agree with its list for the image to carry the stack.

The end-to-end run (a built image, init into an empty folder, `docker compose
up`, a sign-in and `mirobody doctor --probe`) needs Docker and a model key and
is recorded in the pull request that added the command; these are the parts a
clone can check.
"""

from __future__ import annotations

import os
import re
import stat
from pathlib import Path

import pytest

from mirobody.cli import main
from mirobody.stack import (
    ENV_FILE_SETTING,
    PROJECT_SETTING,
    SECRETS,
    STACK_FILES,
    InitError,
    format_missing,
    format_report,
    init_stack,
    read_env,
)

ROOT = Path(__file__).resolve().parents[2]
posix_only = pytest.mark.skipif(os.name != "posix", reason="file modes and uids are POSIX")


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


# -- what it writes -------------------------------------------------------------


def test_writes_every_stack_file_as_the_checkout_has_it(tmp_path: Path) -> None:
    result = init_stack(tmp_path / "stack", ROOT)
    assert [name for name, _ in result.files] == list(STACK_FILES)
    assert {status for _, status in result.files} == {"written"}
    for name in STACK_FILES:
        assert (tmp_path / "stack" / name).read_bytes() == (ROOT / name).read_bytes(), name


def test_a_new_env_holds_every_secret_new_and_hands_itself_to_the_app(tmp_path: Path) -> None:
    result = init_stack(tmp_path, ROOT)
    env = read_env(tmp_path / ".env")
    assert result.env_created and result.missing == []
    assert env[ENV_FILE_SETTING[0]] == ENV_FILE_SETTING[1]
    values = [env[name] for name in SECRETS]
    # deploy.sh's `openssl rand -hex 32`.
    assert all(re.fullmatch(r"[0-9a-f]{64}", value) for value in values)
    assert len(set(values)) == len(SECRETS), "two secrets share a value"
    assert result.setup_token == env["SETUP_TOKEN"]
    # A second install gets its own keys.
    other = tmp_path / "other"
    init_stack(other, ROOT)
    assert read_env(other / ".env")["JWT_KEY"] != env["JWT_KEY"]


def test_a_new_install_is_a_compose_project_of_its_own(tmp_path: Path) -> None:
    # Compose would name both after their folder, and two folders called
    # `mirobody` would then share containers and the database volume.
    first, second = tmp_path / "a" / "mirobody", tmp_path / "b" / "mirobody"
    init_stack(first, ROOT)
    init_stack(second, ROOT)
    names = [read_env(folder / ".env")[PROJECT_SETTING] for folder in (first, second)]
    assert names[0] != names[1]
    # What Compose accepts as a project name, and deploy.sh's own filter.
    assert all(re.fullmatch(r"mirobody-[a-z0-9]+", name) for name in names)


def test_an_existing_env_is_not_asked_for_a_project_name(tmp_path: Path) -> None:
    # Its volumes are named after the project it already runs as.
    (tmp_path / ".env").write_text("MIROBODY_ENV_FILE=./.env\n", encoding="utf-8")
    result = init_stack(tmp_path, ROOT)
    assert PROJECT_SETTING not in result.missing
    assert PROJECT_SETTING not in format_missing(result)


def test_the_python_overlay_is_in_the_stack(tmp_path: Path) -> None:
    # docs/python-analysis.md starts the stack with `-f compose-python.yaml`.
    init_stack(tmp_path, ROOT)
    assert (tmp_path / "compose-python.yaml").read_bytes() == (ROOT / "compose-python.yaml").read_bytes()
    for page in ("docs/python-analysis.md", "docs/python-analysis.zh-CN.md", "docs/python-analysis.ja.md"):
        assert "-f compose.yaml -f compose-python.yaml" in (ROOT / page).read_text(encoding="utf-8"), page


@posix_only
def test_env_is_private_and_the_mounted_files_are_readable_by_the_app(tmp_path: Path) -> None:
    init_stack(tmp_path, ROOT)
    assert _mode(tmp_path / ".env") == 0o600
    # The app container reads its config overlay as uid 10001, not as the
    # person who ran init.
    for name in STACK_FILES:
        assert _mode(tmp_path / name) == 0o644, name


# -- what it keeps --------------------------------------------------------------


def test_a_second_run_changes_nothing(tmp_path: Path) -> None:
    init_stack(tmp_path, ROOT)
    before = (tmp_path / ".env").read_bytes()
    result = init_stack(tmp_path, ROOT)
    assert (tmp_path / ".env").read_bytes() == before
    assert not result.env_created and result.missing == []
    assert {status for _, status in result.files} == {"unchanged"}


def test_an_existing_env_is_never_rewritten_and_what_it_lacks_is_named(tmp_path: Path) -> None:
    original = "DEEPSEEK_API_KEY=sk-not-printed\nPG_PASSWORD=kept-password\n"
    (tmp_path / ".env").write_text(original, encoding="utf-8")
    result = init_stack(tmp_path, ROOT)
    assert (tmp_path / ".env").read_text(encoding="utf-8") == original
    assert not result.env_created
    assert result.missing == [ENV_FILE_SETTING[0], *[s for s in SECRETS if s != "PG_PASSWORD"]]
    warning = format_missing(result)
    for name in result.missing:
        assert name in warning
    # Names, never values.
    assert "kept-password" not in warning and "sk-not-printed" not in warning
    assert "kept-password" not in format_report(result)


def test_an_empty_value_counts_as_missing(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("PG_PASSWORD=\nJWT_KEY=''\n", encoding="utf-8")
    result = init_stack(tmp_path, ROOT)
    assert "PG_PASSWORD" in result.missing and "JWT_KEY" in result.missing


def test_a_changed_stack_file_is_replaced_and_said(tmp_path: Path) -> None:
    init_stack(tmp_path, ROOT)
    (tmp_path / "compose.yaml").write_text("services: {}\n", encoding="utf-8")
    result = init_stack(tmp_path, ROOT)
    assert dict(result.files)["compose.yaml"] == "replaced"
    assert (tmp_path / "compose.yaml").read_bytes() == (ROOT / "compose.yaml").read_bytes()
    assert "replaced" in format_report(result)


def test_the_directory_docker_made_for_a_missing_mount_becomes_the_file(tmp_path: Path) -> None:
    # `docker compose up` with compose.yaml alone leaves exactly this.
    (tmp_path / "docker" / "empty-config.yaml").mkdir(parents=True)
    result = init_stack(tmp_path, ROOT)
    assert (tmp_path / "docker" / "empty-config.yaml").is_file()
    assert dict(result.files)["docker/empty-config.yaml"] == "written"


def test_a_directory_with_something_in_it_is_refused(tmp_path: Path) -> None:
    (tmp_path / "docker" / "empty-config.yaml").mkdir(parents=True)
    (tmp_path / "docker" / "empty-config.yaml" / "x").write_text("x", encoding="utf-8")
    with pytest.raises(InitError, match="is a directory"):
        init_stack(tmp_path, ROOT)


# -- what it says ---------------------------------------------------------------


def test_the_report_names_the_next_steps_and_the_setup_link(tmp_path: Path) -> None:
    result = init_stack(tmp_path, ROOT)
    report = format_report(result)
    for name in STACK_FILES:
        assert name in report
    assert "docker compose up -d" in report
    assert f"http://localhost:18060/setup?token={result.setup_token}" in report
    assert "you@mirobody.ai" in report and "111111" in report
    env = read_env(tmp_path / ".env")
    for name in SECRETS:
        if name != "SETUP_TOKEN":
            assert env[name] not in report, f"the report prints {name}"


def test_a_kept_env_sets_the_port_and_token_in_the_link(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(
        "MIROBODY_ENV_FILE=./.env\nMIROBODY_HOST_PORT=18075\nSETUP_TOKEN=\"abc123\"\n", encoding="utf-8")
    report = format_report(init_stack(tmp_path, ROOT))
    assert "http://localhost:18075/setup?token=abc123" in report


def test_without_a_setup_token_the_report_says_where_the_link_is(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("MIROBODY_ENV_FILE=./.env\n", encoding="utf-8")
    report = format_report(init_stack(tmp_path, ROOT))
    assert "setup?token=" not in report
    assert "docker compose logs mirobody" in report


def test_with_nothing_to_copy_it_says_to_run_the_image(tmp_path: Path) -> None:
    with pytest.raises(InitError, match="docker run"):
        init_stack(tmp_path / "out", tmp_path / "no-stack-here")


def test_a_file_as_the_target_is_refused(tmp_path: Path) -> None:
    (tmp_path / "f").write_text("", encoding="utf-8")
    with pytest.raises(InitError, match="is a file"):
        init_stack(tmp_path / "f", ROOT)


@posix_only
@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root writes anywhere")
def test_a_folder_it_may_not_write_names_the_user_flag(tmp_path: Path) -> None:
    folder = tmp_path / "theirs"
    folder.mkdir()
    folder.chmod(0o555)
    try:
        with pytest.raises(InitError, match=r'--user "\$\(id -u\):\$\(id -g\)"'):
            init_stack(folder, ROOT)
    finally:
        folder.chmod(0o755)


@posix_only
@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root writes anywhere")
def test_a_folder_it_may_not_write_on_a_system_without_uids(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Windows has no os.getuid; the read-only folder is how a POSIX run gets
    # the same PermissionError there.
    monkeypatch.delattr(os, "getuid")
    folder = tmp_path / "theirs"
    folder.mkdir()
    folder.chmod(0o555)
    try:
        with pytest.raises(InitError, match="Choose a folder you can write to") as raised:
            init_stack(folder, ROOT)
        assert "--user" not in str(raised.value)
        # Not mkstemp's random file inside it (Windows verification, 2026-12-11).
        assert f"may not write or read {folder}. " in str(raised.value)
    finally:
        folder.chmod(0o755)


def test_the_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("MIROBODY_STACK_DIR", str(ROOT))
    main(["init", str(tmp_path)])
    out, err = capsys.readouterr()
    assert "docker compose up -d" in out and err == ""
    assert (tmp_path / "compose.yaml").is_file() and (tmp_path / ".env").is_file()

    monkeypatch.setenv("MIROBODY_STACK_DIR", str(tmp_path / "nothing"))
    with pytest.raises(SystemExit, match="docker run"):
        main(["init", str(tmp_path / "second")])


# -- the files that must agree with the lists ------------------------------------


def test_every_file_compose_reads_beside_itself_is_in_the_stack() -> None:
    compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
    referenced = set(re.findall(r"\./(docker/[A-Za-z0-9._-]+)", compose))
    assert referenced, "no ./docker/ path found in compose.yaml"
    assert referenced <= set(STACK_FILES), sorted(referenced - set(STACK_FILES))
    for name in STACK_FILES:
        assert (ROOT / name).is_file(), name


def test_the_image_copies_the_stack_where_init_reads_it() -> None:
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    final = dockerfile.rsplit("\nFROM ", 1)[1].replace("\\\n", " ")
    workdir = re.findall(r"^WORKDIR (\S+)", final, re.M)[-1]
    stack_dir = re.search(r"^ENV MIROBODY_STACK_DIR=(\S+)", final, re.M).group(1)
    copied = set()
    for sources, dest in re.findall(r"^COPY (?!--from)(.+) (\S+)$", final, re.M):
        base = dest if dest.startswith("/") else f"{workdir}/{dest}"
        copied |= {f"{base.rstrip('/')}/{Path(src).name}" for src in sources.split()}
    for name in STACK_FILES:
        assert f"{stack_dir}/{name}" in copied, f"the Dockerfile does not copy {name} to {stack_dir}"


def test_the_build_context_admits_every_stack_file() -> None:
    # .dockerignore is an allowlist: what it does not name, the build never sees.
    allowed = {line[1:].strip() for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
               if line.startswith("!")}
    for name in STACK_FILES:
        parents = {f"{p.as_posix()}/" for p in Path(name).parents if p.as_posix() != "."}
        assert name in allowed or parents & allowed, f".dockerignore keeps {name} out of the image"


def test_init_makes_the_secrets_deploy_sh_makes() -> None:
    deploy = (ROOT / "deploy.sh").read_text(encoding="utf-8")
    assert tuple(re.findall(r"^ensure_secret (\w+)$", deploy, re.M)) == SECRETS
