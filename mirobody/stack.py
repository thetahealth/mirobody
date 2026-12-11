"""``mirobody init``: the Docker Compose stack, written into a folder.

Every documented way to run the published image needed the repository:
``compose.yaml`` and the files it mounts came from a git clone or the source
tarball, and the per-install secrets from ``deploy.sh``. ``compose.yaml``
copied on its own starts the app with a publicly known config-encryption key
and the default database password, and Docker creates a DIRECTORY where a
mounted file is missing, which the app then logs as an unreadable config
(measured 2026-11-30). The image now carries those files (the Dockerfile
copies them to ``MIROBODY_STACK_DIR``), and this writes them out with a
``.env`` of new secrets, so Docker alone is enough::

    docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" \\
        thetahealth4mirobody/mirobody mirobody init /out
    docker compose up -d

Standard library only. Outside the image ``MIROBODY_STACK_DIR`` is unset and
the source is the checkout this package runs from.
"""

from __future__ import annotations

import os
import secrets
import tempfile
from dataclasses import dataclass
from pathlib import Path

#: compose.yaml and every file it reads beside itself: the env_file and the
#: bind mounts. A missing env_file stops `docker compose up`; a missing mount
#: becomes a directory Docker creates in its place. compose-python.yaml is the
#: opt-in overlay docs/python-analysis.md starts the stack with; a folder
#: without it could not follow that page. test_stack_init.py checks this list
#: against compose.yaml, the Dockerfile and .dockerignore.
STACK_FILES = (
    "compose.yaml",
    "compose-python.yaml",
    "docker/empty-environment",
    "docker/empty-config.yaml",
    "docker/local-models.ini",
    "docker/local-models-cpu.ini",
    "docker/minicpm5-2b.jinja",
)

#: The secrets deploy.sh's `ensure_secret` makes for a new install, in its
#: order and as it makes them (32 random bytes, hex). They exist in both
#: languages because deploy.sh runs where no image may exist yet (it can build
#: one) and init where only the image does; test_stack_init.py fails when the
#: two lists differ.
SECRETS = (
    "PG_PASSWORD",
    "PG_ENCRYPTION_KEY",
    "DATABASE_DECRYPTION_KEY",
    "CONFIG_ENCRYPTION_KEY",
    "JWT_KEY",
    "SETUP_TOKEN",
)

#: Without it compose hands the app ./docker/empty-environment, and the secrets
#: in .env reach compose's own substitution (PG_PASSWORD) but not the app.
ENV_FILE_SETTING = ("MIROBODY_ENV_FILE", "./.env")

#: Compose names a project after its folder, and init, in a container, sees
#: every folder as /out. Two folders called `mirobody` would be one project:
#: `docker compose up` in the second recreates the first one's containers on
#: the first one's database volume, with keys that cannot read it. Each new
#: install gets its own name instead, and a second one then stops at the port
#: that is already taken. Never added to an existing .env: the volumes of a
#: running install are named after the project it already has.
PROJECT_SETTING = "COMPOSE_PROJECT_NAME"

DEFAULT_PORT = "18060"


class InitError(Exception):
    """A refusal whose message is the whole explanation, for the terminal."""


@dataclass
class InitResult:
    #: (path relative to the folder, "written" | "replaced" | "unchanged")
    files: list[tuple[str, str]]
    env_created: bool
    #: What a .env that was already there lacks; init never adds it.
    missing: list[str]
    setup_token: str
    port: str


def stack_source() -> Path:
    """MIROBODY_STACK_DIR, which the image sets, else this package's checkout."""
    return Path(os.environ.get("MIROBODY_STACK_DIR") or Path(__file__).resolve().parents[1])


def read_env(path: Path) -> dict[str, str]:
    """`NAME=value` lines as compose reads them: comments and blank lines
    skipped, one pair of surrounding quotes removed. The first of a repeated
    name wins, as deploy.sh's `setting` reads it."""
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = (part.strip() for part in line.split("=", 1))
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values.setdefault(name, value)
    return values


def new_env() -> str:
    """The .env for a new install: every secret new, as deploy.sh makes them."""
    lines = [
        "# Written by `mirobody init`. These keys encrypt what this install stores and",
        "# sign its sessions: keep this file with the database, and never replace one",
        "# (a new key cannot read what the old one wrote).",
        "=".join(ENV_FILE_SETTING),
        *(f"{name}={secrets.token_hex(32)}" for name in SECRETS),
        "",
        "# This install's containers and volumes carry this name (`docker volume ls`),",
        "# so another folder never takes them over. Changing it starts an empty install.",
        f"{PROJECT_SETTING}=mirobody-{secrets.token_hex(3)}",
        "",
        "# A model key can go here too (OPENROUTER_API_KEY=..., DEEPSEEK_API_KEY=...),",
        "# or choose one on the setup page. After any change: docker compose up -d",
        "",
    ]
    return "\n".join(lines)


def _unwritable(path: Path) -> InitError:
    # Windows has no uid, and os.getuid() there raised AttributeError in place
    # of this message (Windows verification, 2026-12-09). What is in the way
    # there is the folder's permissions, not the user a container runs as.
    if not hasattr(os, "getuid"):
        return InitError(f"mirobody init may not write or read {path}. "
                         "Choose a folder you can write to, or give yourself write access to this one.")
    # Docker gives a file written into a bind mount the uid the container runs
    # as: the image's 10001 unless told otherwise. On Linux that uid may not
    # write to the person's folder, and a .env it did write (mode 600) would be
    # unreadable to them and to compose.
    return InitError(
        f"mirobody init, running as uid {os.getuid()}, may not write or read {path}. "
        "Run the container as yourself, so the files are yours:\n"
        '    docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" '
        "thetahealth4mirobody/mirobody mirobody init /out"
    )


def _write_stack_file(data: bytes, dest: Path, name: str) -> str:
    if dest.is_dir():
        # `docker compose up` run with compose.yaml alone leaves an empty
        # directory at every missing mount; the file belongs there instead.
        try:
            dest.rmdir()
        except OSError:
            raise InitError(
                f"{name} is a directory, where compose.yaml mounts a file. Docker creates one "
                "when compose.yaml runs without that file. Remove it (on Linux it belongs to "
                f"root: sudo rm -r {name}) and run mirobody init again."
            )
        status = "written"
    elif dest.exists():
        if dest.read_bytes() == data:
            return "unchanged"
        status = "replaced"
    else:
        status = "written"
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd, tmp = tempfile.mkstemp(dir=dest.parent, prefix=f".{dest.name}.")
    except PermissionError as exc:
        # Its filename is the random one mkstemp tried, which the person never
        # chose (Windows verification, 2026-12-11); name their folder instead.
        raise PermissionError(exc.errno, exc.strerror, str(dest.parent)) from exc
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        # mkstemp makes 600, and compose mounts these into containers that run
        # as other users: the app reads its config overlay as uid 10001.
        os.chmod(tmp, 0o644)
        os.replace(tmp, dest)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return status


def init_stack(target: Path, source: Path) -> InitResult:
    """Write STACK_FILES from `source` into `target`, and a .env with new
    secrets unless one is there. A stack file is the image's own and is
    replaced when it differs, which makes running a newer image's init the
    upgrade; .env is never changed, because a new key against an existing
    database leaves it unreadable."""
    if not (source / STACK_FILES[0]).is_file():
        raise InitError(
            f"mirobody init copies the compose files the Docker image carries, and {source} has none. "
            "Run it from the image:\n"
            '    docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" '
            "thetahealth4mirobody/mirobody mirobody init /out\n"
            "or set MIROBODY_STACK_DIR to a Mirobody checkout."
        )
    if target.exists() and not target.is_dir():
        raise InitError(f"{target} is a file; mirobody init writes into a folder.")
    files: list[tuple[str, str]] = []
    try:
        target.mkdir(parents=True, exist_ok=True)
        for name in STACK_FILES:
            files.append((name, _write_stack_file((source / name).read_bytes(), target / name, name)))
        env_path = target / ".env"
        try:
            # O_EXCL: a .env that appears between a check and the write is
            # still never overwritten.
            fd = os.open(env_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            env = read_env(env_path)
            env_created = False
        else:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(new_env())
            env = read_env(env_path)
            env_created = True
    except PermissionError as exc:
        raise _unwritable(Path(exc.filename or target))
    wanted = [ENV_FILE_SETTING[0], *SECRETS]
    return InitResult(
        files=files,
        env_created=env_created,
        missing=[name for name in wanted if not env.get(name)],
        setup_token=env.get("SETUP_TOKEN", ""),
        port=env.get("MIROBODY_HOST_PORT") or DEFAULT_PORT,
    )


def format_report(result: InitResult) -> str:
    """What was written and what to run next, for stdout."""
    lines = ["mirobody init wrote the Docker Compose stack:"]
    lines += [f"  {status:<9}  {name}" for name, status in result.files]
    if result.env_created:
        lines.append(f"  {'created':<9}  .env, with new keys for this install ({', '.join(SECRETS)})")
        lines.append("Keep .env with the database: its keys decrypt what the app stores.")
    else:
        lines.append(f"  {'kept':<9}  .env, unchanged")
    url = f"http://localhost:{result.port}"
    lines += ["", "Next, in this folder:", "    docker compose up -d"]
    if result.setup_token:
        lines.append(f"Then choose a model at {url}/setup?token={result.setup_token}")
    else:
        lines.append(f"Then open {url}; with no SETUP_TOKEN in .env, `docker compose logs mirobody` prints the setup link.")
    lines.append("Demo sign-in: you@mirobody.ai, code 111111 on the Email code tab.")
    return "\n".join(lines)


def format_missing(result: InitResult) -> str:
    """The warning for a kept .env that lacks settings, for stderr; empty when none."""
    if not result.missing:
        return ""
    return (
        f".env was already here and lacks {', '.join(result.missing)}; mirobody init adds nothing to an\n"
        "existing .env, because a new key against an existing database leaves it unreadable. Without\n"
        "them the app runs on the public defaults. For a new install with no data to keep:\n"
        "    docker compose down -v && rm .env\n"
        "and run mirobody init again. To keep the data, the values it needs are in\n"
        "https://github.com/thetahealth/mirobody/blob/main/SECURITY.md#deploying-mirobody-safely"
    )
