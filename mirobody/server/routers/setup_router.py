"""The first-run page's API: choose a vendor key, or run every model locally.

`GET /api/setup` says whether a model is still needed and what each choice
takes; it returns no saved value. `POST /api/setup` changes where health data
is sent, so it takes the setup token: `SETUP_TOKEN` from `.env`, which
`deploy.sh` generates, or the one the app prints at startup while no model is
set up. Once one is, the token alone no longer changes it: the request must
also come from a signed-in session, which the JWT middleware has already held
to its second factor. A token copied out of an old log, or out of a log
shipper, is then not enough to point every later question at another server.
A key is saved only after one real request through it succeeds; a local
address only when the server there serves the models the local entries name.
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import os
import secrets
import time
import urllib.error
import urllib.request
from typing import Any, Literal

from fastapi import APIRouter, Header, Request
from pydantic import BaseModel

from mirobody.server.envelope import err, ok
from mirobody.kernel.ops import is_driver_exception

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/setup", tags=["setup"])

#: What the page calls each vendor. The key names and where to get one are
#: `KEYS_URL`; which model a key turns on is the MODELS table.
_LABELS = {
    "OPENROUTER_API_KEY": "OpenRouter",
    "DASHSCOPE_API_KEY": "Alibaba Cloud Model Studio (Qwen)",
    "GOOGLE_API_KEY": "Google Gemini",
    "OPENAI_API_KEY": "OpenAI",
    "ANTHROPIC_API_KEY": "Anthropic",
    "DEEPSEEK_API_KEY": "DeepSeek",
}

_token = os.environ.get("SETUP_TOKEN") or secrets.token_urlsafe(18)
_failures: dict[str, list[float]] = {}
_MAX_FAILURES, _FAILURE_WINDOW_SEC = 10, 600
#: One save at a time: two would each check a key against a state the other
#: is about to change.
_save_lock = asyncio.Lock()


def setup_token() -> str:
    return _token


def _client(request: Request) -> str:
    return request.client.host if request.client else "?"


def _trusted(request: Request, token: str) -> bool:
    """The token matches; a wrong or missing one counts toward the client's
    limit. Compared as bytes: `compare_digest` refuses a non-ASCII str with
    a TypeError, which was a 500."""
    if token and hmac.compare_digest(token.encode(), _token.encode()):
        return True
    now = time.monotonic()
    if len(_failures) > 1000:
        for client in [c for c, times in _failures.items() if not times or now - times[-1] >= _FAILURE_WINDOW_SEC]:
            del _failures[client]
    _failures.setdefault(_client(request), []).append(now)
    return False


def _refused(client: str) -> bool:
    """Ten wrong tokens in ten minutes from one address. Asked only after a
    wrong one: behind a proxy every client shares an address, and the owner's
    right token must still work while a guesser is being refused. Only the
    last ten are kept: they are all the answer needs."""
    now = time.monotonic()
    recent = [t for t in _failures.get(client, []) if now - t < _FAILURE_WINDOW_SEC]
    _failures[client] = recent[-_MAX_FAILURES:]
    return len(recent) >= _MAX_FAILURES


def _would_leave(changes: dict[str, str], cleared: frozenset[str]):
    """The lookup (`llm.Lookup`) of the state a save would leave: `changes`
    applied, the page's other choices gone, everything else as it is. Asked
    instead of changing `os.environ` for the check, which every other request
    in this process reads: a chat summary sent mid-check went to the vendor
    under a key nobody had accepted yet."""
    from mirobody.kernel.infra.config import safe_read_cfg

    def lookup(n: str) -> str:
        if n in changes:
            return changes[n]
        return "" if n in cleared else (safe_read_cfg(n, "") or "")

    return lookup


def _local_setup() -> dict[str, Any]:
    from mirobody.kernel.infra.config.config import global_config

    cfg = global_config()
    value = cfg.get("LOCAL_SETUP") if cfg else None
    return value if isinstance(value, dict) else {}


_TIER_FIELDS = (("download_gb", float), ("memory_gb", float), ("answer_s", float), ("checks", str), ("measured_on", str))


def _tiers() -> list[dict[str, Any]]:
    """The sizes LOCAL_SETUP offers, smallest first, with what each needs and
    how it measured. A figure the config does not give is null: unmeasured,
    and the page says so rather than show a guess."""
    out = []
    for row in _local_setup().get("tiers") or []:
        if not isinstance(row, dict) or not row.get("id") or not row.get("agent"):
            continue
        tier: dict[str, Any] = {"id": str(row["id"]), "agent": str(row["agent"]), "ocr": str(row.get("ocr") or ""),
                                "sees": bool(row.get("sees"))}
        for name, kind in _TIER_FIELDS:
            value = row.get(name)
            tier[name] = kind(value) if value not in (None, "") else None
        out.append(tier)
    return out


def _machine() -> dict[str, Any] | None:
    """The machine the local models would run on, as deploy.sh found it
    (kernel/infra/config/hardware.py), with how each size runs there and the one to
    suggest. None when nothing says: a container started without deploy.sh
    sees only itself, and a guess from inside it would be about Docker's VM."""
    from mirobody.kernel.infra.config import hardware

    machine = hardware.current()
    if machine is None:
        return None
    rows = [row for row in _local_setup().get("tiers") or [] if isinstance(row, dict) and row.get("id") and row.get("agent")]
    pick = hardware.recommend(rows, machine)
    return {"describe": hardware.describe(machine), "runs_on": hardware.runs_on(machine),
            "memory_gb": machine.memory_gb, "os": machine.os,
            "gpus": [{"vendor": g.vendor, "name": g.name, "memory_gb": g.memory_gb, "shared": g.shared}
                     for g in machine.gpus],
            "fits": pick["fits"], "recommended": pick["size"]}


def _candidates() -> list[str]:
    urls = _local_setup().get("base_urls") or []
    return [str(u) for u in urls if str(u).startswith(("http://", "https://"))]


def _chat_model() -> str:
    """The model the chat page preselects, which is what a person knows it by
    ("qwen4-35b-a3b"), rather than the entry's name ("local"): the first entry
    `/api/models` lists. It was `chat_default`, the MODELS table alone, so
    the page said "Answers now come from qwen3.8-flash" while the chat page
    had nothing to choose (#413)."""
    from mirobody.agent import registry
    from mirobody.kernel.infra.config.llm import chat_entries

    offered = registry.available_models()
    return str((chat_entries().get(offered[0]) or {}).get("model") or offered[0]) if offered else ""


def _entry_for_key(name: str, lookup: Any = None, *, chat: bool = True) -> tuple[str, dict] | None:
    """The first chat entry (or, `chat=False`, utility entry) reading key `name`."""
    from mirobody.kernel.infra.config.llm import chat_entries, model_entries

    entries = chat_entries(lookup) if chat else {
        n: e for n, e in model_entries(lookup).items() if str(e.get("chat", "")).lower() in ("false", "0", "no", "off")}
    for entry_name, entry in entries.items():
        if str(entry.get("api_key") or "") == name:
            return entry_name, entry
    return None


def _configured_model(entry_name: str) -> str:
    """The model `config.llm.yaml` writes for an entry, before any `model_env`."""
    from mirobody.kernel.infra.config.llm import model_entries

    return str((model_entries(lambda _name: "").get(entry_name) or {}).get("model") or "")


def _model_field(found: tuple[str, dict] | None, fixed: frozenset[str]) -> dict[str, Any]:
    """What the page shows to let a person change an entry's model: the model
    in use, the one the config writes, and the variable that holds a change."""
    if not found:
        return {"model": "", "default": "", "env": "", "in_env_file": False}
    env = str(found[1].get("model_env") or "")
    return {"model": str(found[1].get("model") or ""), "default": _configured_model(found[0]),
            "env": env, "in_env_file": bool(env) and env in fixed}


_LOCAL_ROLES = (("agent", "local"), ("utils", "local-utils"), ("ocr", "local-ocr"))


def _local_models(lookup: Any = None) -> dict[str, str]:
    from mirobody.kernel.infra.config.llm import model_entries

    table = model_entries(lookup)
    return {role: str((table.get(entry) or {}).get("model") or "") for role, entry in _LOCAL_ROLES}


def _local_entries() -> dict[str, dict]:
    from mirobody.kernel.infra.config.llm import model_entries

    table = model_entries()
    return {entry: table[entry] for _, entry in _LOCAL_ROLES if entry in table}


def _server_key(entry: str) -> tuple[str, str]:
    """The variable a local entry's `server_key` names, and its value: the
    key that entry's server was started with (`llama-server --api-key`).
    Read like every key, from the environment and the config files; the page
    has no field for it and saves none."""
    from mirobody.kernel.infra.config.llm import read_api_key

    name = str((_local_entries().get(entry) or {}).get("server_key") or "").strip()
    return name, read_api_key(name) if name else ""


def _key_refused(addresses: list[str]) -> Any:
    """The answer when every server that replied asked for a key and was not
    sent the one it was started with. Said instead of "no model server
    answered": it did answer, and starting it again, which that sentence
    asks for, changes nothing."""
    name = _server_key("local")[0]
    fix = (f"put that key in .env as {name}, then run docker compose up -d" if name else
           "name the variable that holds it in the local entries' server_key (config.llm.yaml)")
    return err(400, f"The model server at {', '.join(addresses)} asks for the key it was started with "
                    f"(llama-server --api-key): {fix}.")


def _model_change(found: tuple[str, dict] | None, chosen: str, fixed: frozenset[str]) -> dict[str, str] | Any:
    """`{variable: value}` for a model a person typed for an entry: {} when
    they typed nothing or the entry has no `model_env`, "" for the configured
    model itself (so a later config update reaches them); or the error
    envelope, when `.env` holds the variable or the name cannot be one."""
    chosen = chosen.strip()
    if not chosen or not found or not found[1].get("model_env"):
        return {}
    env = str(found[1]["model_env"])
    if env in fixed:
        return {} if chosen == str(found[1].get("model") or "") else err(409, f"{env} is set in .env; change it there.")
    if len(chosen) > 200 or any(c.isspace() for c in chosen):
        return err(400, "A model name has no spaces, like anthropic/claude-sonnet-5.5 or qwen3.8-flash.")
    return {env: "" if chosen == _configured_model(found[0]) else chosen}


def _served(base_url: str, api_key: str, refused: list[str] | None = None) -> dict[str, str]:
    """Model id -> status as the server reports it: llama.cpp's router says
    unloaded, loading or loaded; any other server just lists what it serves.
    A server that answers 401 is added to `refused`, when one is given."""
    root = base_url.rstrip("/").removesuffix("/v1")
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    for url, router_listing in ((root + "/models", True), (base_url.rstrip("/") + "/models", False)):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=5) as response:
                import json

                rows = json.load(response).get("data") or []
        except urllib.error.HTTPError as e:
            if e.code == 401 and refused is not None and base_url not in refused:
                refused.append(base_url)
            continue
        except Exception:
            continue
        return {str(m.get("id")): (str((m.get("status") or {}).get("value") or "ready") if router_listing else "ready")
                for m in rows}
    return {}


def _ask_router(base_url: str, action: str, model: str, api_key: str) -> bool:
    """POST `{"model": model}` to llama.cpp's router at `/models/<action>`
    (`load`, `unload`); False from another server, which has no such call."""
    import json

    root = base_url.rstrip("/").removesuffix("/v1")
    headers = {"Content-Type": "application/json"} | ({"Authorization": f"Bearer {api_key}"} if api_key else {})
    request = urllib.request.Request(f"{root}/models/{action}", json.dumps({"model": model}).encode(), headers)
    try:
        urllib.request.urlopen(request, timeout=10).close()
    except Exception as e:
        logger.info("router call not made: action=%s error_type=%s", action, type(e).__name__)
        return False
    return True


def _load(base_url: str, model: str, api_key: str) -> bool:
    """Ask the router to fetch and load a model now rather than on the first question."""
    return _ask_router(base_url, "load", model, api_key)


def _unload(base_url: str, model: str, api_key: str) -> bool:
    return _ask_router(base_url, "unload", model, api_key)


#: How long the reader waits for the answering model before loading anyway. A
#: first load includes the download, 31 GB for the large size.
PRELOAD_WAIT_SEC = 6 * 3600.0
_PRELOAD_POLL_SEC = 2.0
#: A load the router has not started this long after asking is not coming.
_PRELOAD_START_SEC = 30.0
#: How long a change of size waits for the router to unload what it held.
_UNLOAD_WAIT_SEC = 60.0
#: Running preloads, held so the event loop does not drop them unfinished.
_preloading: set[asyncio.Task] = set()


def _load_order(models: dict[str, str], base_url: str, ocr_base_url: str, key: str,
                ocr_key: str) -> list[tuple[str, str, str]]:
    """The answering model, then the reader: --fit sizes each to the GPU
    memory free when it loads, so the second is the one squeezed, and the
    reader is the smaller loss (benchmarks/local_models/GPU.md)."""
    loads = [(base_url, models["agent"], key)] if models.get("agent") else []
    if models.get("ocr") and models["ocr"] != models.get("agent"):
        loads.append((ocr_base_url, models["ocr"], ocr_key))
    return loads


def _make_room(address: str, model: str, api_key: str) -> None:
    """Unload what the router holds beside `model` before `model` loads.
    Choosing the large size with GLM-OCR loaded left 8 layers' experts in
    system memory, and prompts read 7 times slower (RTX 4090, 2026-12-10,
    benchmarks/local_models/GPU.md)."""
    held = _served(address, api_key)
    if held.get(model) == "loaded":
        return
    others = [m for m, status in held.items() if m != model and status in ("loaded", "loading")]
    for other in others:
        _unload(address, other, api_key)
    deadline = time.monotonic() + _UNLOAD_WAIT_SEC
    while others and time.monotonic() < deadline:
        time.sleep(_PRELOAD_POLL_SEC)
        held = _served(address, api_key)
        if not any(held.get(m) in ("loaded", "loading", "unloading") for m in others):
            break


async def _preload(loads: list[tuple[str, str, str]]) -> None:
    """Load each model in turn, the first alone and the next once the router
    has finished loading the one before (or never started it)."""
    from mirobody.kernel.infra.config.served import served_status

    try:
        if loads:
            await asyncio.to_thread(_make_room, *loads[0])
        for i, (address, model, api_key) in enumerate(loads):
            if not await asyncio.to_thread(_load, address, model, api_key) or i == len(loads) - 1:
                continue
            asked, started, status = time.monotonic(), False, None
            while time.monotonic() - asked < PRELOAD_WAIT_SEC:
                status = await asyncio.to_thread(served_status, address, model, api_key=api_key)
                started = started or status == "loading"
                # A child that exits while loading (out of GPU memory) goes
                # back to `unloaded`, not `failed` (benchmarks/local_models/
                # gpu_check.py), so `unloaded` once started is an end too.
                waited = time.monotonic() - asked
                if status in (None, "loaded", "failed") or (
                        status == "unloaded" and (started or waited > _PRELOAD_START_SEC)):
                    break
                await asyncio.sleep(_PRELOAD_POLL_SEC)
            duration_ms = int((time.monotonic() - asked) * 1000)
            logger.info("waited for the answering model before the reader: model=%s status=%s duration_ms=%d",
                        model, status, duration_ms)
    except Exception as e:
        logger.info("models not preloaded in order: error_type=%s", type(e).__name__)


@router.get("")
async def setup_state(request: Request, x_setup_token: str = Header(default="")) -> Any:
    """Anyone may learn whether a model is needed and what each choice takes;
    which keys are set, the model in use and the local address take the token."""
    from mirobody.agent import registry
    from mirobody.kernel.infra.config import settings
    from mirobody.kernel.infra.config.llm import KEYS_URL, chat_default

    trusted = bool(x_setup_token) and _trusted(request, x_setup_token)
    # `trusted` is in the answer, so this route checks a token as the POST
    # does and is limited the same way.
    if x_setup_token and not trusted and _refused(_client(request)):
        return err(429, "Too many wrong setup tokens. Wait ten minutes.")
    fixed = settings.set_in_environment() if trusted else frozenset()
    providers = []
    for name, url in KEYS_URL.items():
        chat = _model_field(_entry_for_key(name), fixed)
        utils = _model_field(_entry_for_key(name, chat=False), fixed)
        providers.append({"key": name, "label": _LABELS.get(name, name), "get_key_url": url,
                          "model": chat["model"], "chat_model": chat, "utils_model": utils,
                          "set": trusted and bool(os.environ.get(name)), "in_env_file": name in fixed})
    local = _local_setup()
    local_entries = _local_entries()
    base_url = (os.environ.get("LOCAL_BASE_URL") or "") if trusted else ""
    ocr_base_url = os.environ.get("LOCAL_OCR_BASE_URL") or base_url
    models = _local_models()
    # Which GPU and how much memory say what the machine is: for whoever holds the token.
    machine = await asyncio.to_thread(_machine) if trusted else None
    status = {}
    if base_url:
        status = await asyncio.to_thread(_served, base_url, _server_key("local")[1])
        if ocr_base_url != base_url:
            status = {**status, **await asyncio.to_thread(_served, ocr_base_url, _server_key("local-ocr")[1])}
    return ok({
        # Whether a key or a local server is still missing. It also decides
        # whether the token alone may change the choice (`setup_save`), so it
        # stays the MODELS table's answer; whether the chat page can use what
        # is set up is `chat_unavailable`.
        "needed": chat_default() is None,
        "trusted": trusted,
        "chat_model": _chat_model() if trusted else "",
        "chat_unavailable": registry.chat_unavailable() if trusted else "",
        "providers": providers,
        "local": {
            "configured": bool(base_url),
            "base_url": base_url,
            "candidates": _candidates(),
            "models": models,
            "model_fields": {role: _model_field((entry, local_entries[entry]) if entry in local_entries else None, fixed)
                             for role, entry in _LOCAL_ROLES},
            "status": {role: status.get(model, "missing") for role, model in models.items() if model} if base_url else {},
            "tiers": _tiers(),
            "machine": machine,
            "preset": local.get("preset") or "",
            "in_env_file": "LOCAL_BASE_URL" in fixed,
        },
    })


class SetupChoice(BaseModel):
    mode: Literal["key", "local"]
    name: str = ""
    value: str = ""
    base_url: str = ""
    ocr_base_url: str = ""
    #: The model to run, when not the one the config writes: the chat model
    #: beside a key (`model`) and the one that reads documents with it
    #: (`utils_model`); the agent (`model`) and the OCR model (`ocr_model`)
    #: on a local server. Empty keeps what is in use.
    model: str = ""
    utils_model: str = ""
    ocr_model: str = ""


@router.get("/local")
async def setup_local(request: Request, base_url: str = "", x_setup_token: str = Header(default="")) -> Any:
    """The models a local server serves, for the page to offer: at `base_url`,
    or at the first of the usual addresses that answers. Takes the token: it
    makes this server send a request to an address the caller names."""
    if not _trusted(request, x_setup_token):
        if _refused(_client(request)):
            return err(429, "Too many wrong setup tokens. Wait ten minutes.")
        return err(403, "The setup token is wrong.")
    from mirobody.kernel.infra.config.llm import chat_default

    given = base_url.strip()
    if given and not given.startswith(("http://", "https://")):
        return err(400, "Give the address of the model server, e.g. http://host.docker.internal:8080/v1.")
    # An address the caller names is sent the key only by someone who could
    # also save it there: once a model is set up, that takes a signed-in
    # session as well as the token (`setup_save`). Otherwise a token copied
    # out of an old log would collect the key at a server of its choosing.
    key, refused = _server_key("local")[1], []
    withheld = bool(key and given) and chat_default() is not None and not getattr(request.state, "user_id", 0)
    for candidate in [given] if given else _candidates():
        served = await asyncio.to_thread(_served, candidate, "" if withheld else key, refused)
        if served:
            return ok({"base_url": candidate, "served": [{"id": m, "status": s} for m, s in sorted(served.items())],
                       "models": _local_models()})
    if refused and withheld:
        return err(401, "That server asks for a key. Sign in to check it: once a model is set up, "
                        "the setup token alone does not send the key to an address it names.")
    if refused:
        return _key_refused(refused)
    return err(400, f"No model server answered at {given or ', '.join(_candidates())}. Start it and try again.")


@router.post("")
async def setup_save(choice: SetupChoice, request: Request, x_setup_token: str = Header(default="")) -> Any:
    from mirobody.kernel.infra.config.llm import chat_default

    if not _trusted(request, x_setup_token):
        if _refused(_client(request)):
            return err(429, "Too many wrong setup tokens. Wait ten minutes.")
        return err(403, "The setup token is wrong. It is SETUP_TOKEN in the .env next to compose.yaml, "
                        "or the one the app prints at startup while no model is set up.")
    if chat_default() is not None and not getattr(request.state, "user_id", 0):
        return err(401, "Sign in to change the model. Once a model is set up, the setup token alone does not change it.")
    async with _save_lock:
        try:
            return await _save(choice)
        except Exception as e:
            logger.warning("setup not saved: error_type=%s", type(e).__name__, exc_info=not is_driver_exception(e))
            return err(500, f"The choice could not be saved ({type(e).__name__}); the app's log has the details.")


async def _save(choice: SetupChoice) -> Any:
    from mirobody.agent import probe, registry
    from mirobody.kernel.infra.config import settings
    from mirobody.kernel.infra.config.llm import KEYS_URL, chat_default

    fixed = settings.set_in_environment()
    if choice.mode == "key":
        name, value = choice.name.strip(), choice.value.strip()
        if name not in KEYS_URL or not value:
            return err(400, "Choose a supported service and paste its key.")
        if name in fixed:
            return err(409, f"{name} is set in .env; change it there.")
        chat = _entry_for_key(name)
        if not chat:
            return err(400, f"No chat model uses {name}.")
        models: dict[str, str] = {}
        for found, chosen in ((chat, choice.model), (_entry_for_key(name, chat=False), choice.utils_model)):
            change = _model_change(found, chosen, fixed)
            if not isinstance(change, dict):
                return change
            models.update(change)
        # Tried in the state the save would leave: the page's earlier choices
        # gone, `.env` as it is, the model as typed. A key there that ranks
        # higher would keep answering, so the page says so instead of saving.
        from mirobody.kernel.infra.config.llm import chat_entries, read_api_key

        lookup = _would_leave({name: value, **models}, settings.allowed_names() - fixed)
        winner = chat_default(lookup) or ""
        entry = chat_entries(lookup).get(winner) or {}
        winner_key = str(entry.get("api_key") or "")
        passed, detail = False, ""
        if winner_key == name:
            def resolve(n: str) -> str | None:
                return (read_api_key(n, lookup) if n.endswith("_API_KEY") else lookup(n)) or None

            try:
                passed, detail = await asyncio.wait_for(probe._chat(winner, resolve=resolve, entry=entry), timeout=90)
            except Exception as e:
                # A model name the vendor does not know answers 404 or 400 here.
                passed, detail = False, f"{type(e).__name__} (check the key, and the model name {entry.get('model')})"
        if not winner:
            return err(400, f"No chat model uses {name}.")
        if winner_key != name:
            return err(409, f"{winner_key or winner} is set in .env and is used before {name}; change it there.")
        if not passed:
            return err(400, f"The key did not work: {detail}")
        await settings.save(dict.fromkeys(settings.allowed_names() - fixed, "") | {name: value} | models)
    else:
        from mirobody.kernel.infra.config.llm import endpoint_value

        given = choice.base_url.strip()
        # deploy.sh writes the compose model service's address into .env; the
        # page still chooses which models it runs. Only another address is
        # refused, and the address .env names is the one tried.
        if "LOCAL_BASE_URL" in fixed:
            pinned = endpoint_value("LOCAL_BASE_URL").strip()
            if given and given.rstrip("/") != pinned.rstrip("/"):
                return err(409, f"LOCAL_BASE_URL is set in .env ({pinned}); change it there.")
            given = pinned
        # A vendor key is chosen before the local models whenever both exist.
        keys_in_env = sorted(n for n in fixed if n in KEYS_URL)
        if keys_in_env:
            return err(409, f"{', '.join(keys_in_env)} is set in .env, and a key is used before local models. "
                            "Remove it from .env, run docker compose up -d, and choose local again.")
        if given and not given.startswith(("http://", "https://")):
            return err(400, "Give the address of the model server, e.g. http://host.docker.internal:8080/v1.")
        changes: dict[str, str] = {}
        table = _local_entries()
        for role, chosen in (("agent", choice.model), ("ocr", choice.ocr_model)):
            entry = "local" if role == "agent" else "local-ocr"
            change = _model_change((entry, table[entry]) if entry in table else None, chosen, fixed)
            if not isinstance(change, dict):
                return change
            changes.update(change)
        models = _local_models(_would_leave(changes, frozenset()))
        wanted = sorted({m for m in models.values() if m})
        base_url, ocr_base_url, answers, refused = "", "", [], []
        pinned_ocr = endpoint_value("LOCAL_OCR_BASE_URL").strip() if "LOCAL_OCR_BASE_URL" in fixed else ""
        key, ocr_key = _server_key("local")[1], _server_key("local-ocr")[1]
        for candidate in [given] if given else _candidates():
            ocr = pinned_ocr or (choice.ocr_base_url.strip() if given else "") or candidate
            served = await asyncio.to_thread(_served, candidate, key, refused)
            if ocr != candidate:
                served = {**served, **await asyncio.to_thread(_served, ocr, ocr_key, refused)}
            if served and not set(wanted) - set(served):
                base_url, ocr_base_url = candidate, ocr
                break
            if served:
                answers.append(f"{candidate} serves {', '.join(sorted(served))}")
        if not base_url:
            if answers:
                return err(400, f"No server serves {', '.join(wanted)}: {'; '.join(answers)}.")
            if refused:
                return _key_refused(refused)
            tried = given or ", ".join(_candidates())
            return err(400, f"No model server answered at {tried}. Start it and try again.")
        chosen = dict.fromkeys(KEYS_URL, "") | {"LOCAL_BASE_URL": base_url, "LOCAL_OCR_BASE_URL": ocr_base_url} | changes
        await settings.save({name: value for name, value in chosen.items() if name not in fixed})
        # In the background: the answering model may be downloading for an hour.
        preload = asyncio.create_task(_preload(_load_order(models, base_url, ocr_base_url, key, ocr_key)))
        _preloading.add(preload)
        preload.add_done_callback(_preloading.discard)

    registry.reload_llm_clients()
    # Kept either way: it worked, and the utility entries read the same key or
    # server (reading a report, naming an indicator). What fails is the chat
    # page, which lists only what the agent offers: answering "ready" here is
    # what #413 reported. 424, not 400 or 409: the web client titles those
    # "the service did not accept this key" and "this is set in .env"; any
    # other code it titles "That did not work." and shows this reason under it.
    if problem := registry.chat_unavailable():
        return err(424, f"Saved, but the chat page has no model to offer. {problem}")
    return ok({"needed": chat_default() is None, "chat_model": _chat_model()})
