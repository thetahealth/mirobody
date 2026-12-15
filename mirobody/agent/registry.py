"""The one agent, and how a deployment replaces it.

mirobody ships exactly one agent (`MirobodyAgent`, on the deepagents harness
) and does not switch between agents at request time. What this module
provides is REPLACEMENT, from two places: an installed distribution that
declares a `mirobody.agents` entry point (a `pip install`ed harness) is looked
at first, then the `AGENT_DIRS` directories in order; the first class that
defines `generate_response` becomes the agent for the whole process. A
deployment that wants its own harness ships it as a plugin or points
`AGENT_DIRS` at its own directory (an overlay replaces the list, it does not
append to it) and never touches this package; everything else: the MCP
tools, the chat endpoints, the wire format: is the same.

The contract a replacement has to meet is the two methods on `AbstractAgent`.
The per-agent config keys that used to be suffixed with the agent's name
(`PROVIDERS_<NAME>`, `PROMPTS_<NAME>`, ...) are plain `MODELS`, `PROMPTS`,
`ALLOWED_TOOLS`, `DISALLOWED_TOOLS`: one agent, one set of keys.

This module holds the process-wide state the chat layer reads (the agent
class and its LLM clients) and nothing else. It does not import LangChain.
"""

from __future__ import annotations

import inspect
import logging
import os
from collections.abc import AsyncGenerator
from types import ModuleType
from typing import Any

from mirobody.kernel.infra import Config, global_config
from mirobody.kernel.plugin_dirs import GROUP_AGENTS, entry_point_modules, import_plugin_module, resolve_plugin_dir

logger = logging.getLogger(__name__)

#-----------------------------------------------------------------------------


class AbstractAgent:
    """What a replacement agent has to provide: the whole contract, here.

    `__init__` receives the `MODELS` / `PROMPTS` / `ALLOWED_TOOLS` /
    `DISALLOWED_TOOLS` settings merged with the turn's own values, so it takes
    `**kwargs` and reads what it knows.

    `load_llm_clients` is optional: given the `MODELS` chat entries it returns
    `{entry name: client}`. Its names are what the chat page may offer: the
    page lists those that are set up, so leaving one out hides it even when
    its key is there (#413). An agent that needs no model returns `{}`, and
    the web chat page then has nothing to choose.
    """

    def __init__(self, **kwargs):
        pass

    async def generate_response(
        self,
        user_id: str,
        messages: list[dict[str, Any]],
        language: str = "",
        session_id: str = "",
        file_list: list[dict[str, Any]] | None = None,
        provider: str = "",
        prompt_name: str = "",
        **kwargs: Any,
    ) -> AsyncGenerator[dict[str, Any], None]:
        """One turn, as the blocks in `agent/wire/blocks.py`.

        Yield `{"type": "text", "text": ...}` for the answer and any of
        `reasoning` / `tool_call` / `tool_result` / `usage` / `notice` /
        `interrupt` / `error` beside it. `start`, `heartbeat` and `end` are the
        chat layer's, not yours. `agent/README.md` has the field table.

        `user_id` is the person whose record this turn is ABOUT (the care-circle
        target when someone is asking on another's behalf), already authorised;
        `record_owner` is then that person's name, and "" on the asker's own.
        `may_write` says whether the asker may change that record (true on
        their own). `messages` carries ONLY this turn; conversation state
        belongs to the agent (the shipped one keys a LangGraph checkpointer on
        `session_id`). `file_list` is this turn's attachments as
        `{"file_key", "file_name", …}` dicts. `timezone` also arrives, and
        `**kwargs` is required: the chat layer may add a keyword without
        breaking a plugin that predates it.
        """
        raise NotImplementedError
        yield {}  # pragma: no cover - makes this an async generator

    @classmethod
    def load_llm_clients(cls, llm_client_config: dict[str, Any]) -> dict[str, Any]:
        return {}


#-----------------------------------------------------------------------------

_agent_class: type | None = None
_llm_clients: dict[str, Any] = {}


def _agent_classes_in(module: ModuleType, module_name: str) -> list[type]:
    """Classes DEFINED in `module` (not imported into it) with a `generate_response`."""
    try:
        classes = inspect.getmembers(module, predicate=inspect.isclass)
    except Exception:
        logger.warning("could not inspect an agent module: module_kind=%s", type(module).__name__)
        return []
    found = []
    for _, klass in classes:
        if inspect.isabstract(klass) or klass.__module__ != module_name or klass is AbstractAgent:
            continue
        if callable(getattr(klass, "generate_response", None)):
            found.append(klass)
    return found


def load_agent(dirs: list[str], config: Config | None = None) -> type | None:
    """Installed `mirobody.agents` plugins first, then `dirs` in order; the
    first agent class found becomes THE agent.

    Every further candidate is logged by name and ignored: there is no second
    slot. Loads the agent's LLM clients from the `MODELS` table when the
    class offers `load_llm_clients`. Returns the class, or None when no
    directory yielded one (the chat endpoints then answer "no agent").
    """
    global _agent_class, _llm_clients

    candidates: list[type] = []
    for module in entry_point_modules(GROUP_AGENTS):
        candidates.extend(_agent_classes_in(module, module.__name__))
    for dir in dirs or []:
        if not dir:
            continue
        target_directory, module_name_prefix = resolve_plugin_dir(dir)
        if not target_directory:
            logger.warning("an AGENT_DIRS entry is not a directory")
            continue
        try:
            entries = sorted(os.scandir(target_directory), key=lambda e: e.name)
        except Exception:
            logger.warning("could not scan an AGENT_DIRS directory")
            continue
        for entry in entries:
            if entry.is_dir() or not entry.name.lower().endswith(".py") \
                    or entry.name.startswith("_") or entry.name.startswith("test_"):
                continue
            try:
                module_name, module = import_plugin_module(target_directory, module_name_prefix, entry.name)
            except Exception as e:
                logger.warning("could not import an agent module: error_type=%s", type(e).__name__)
                continue
            candidates.extend(_agent_classes_in(module, module_name))

    if not candidates:
        logger.warning("no agent class found in AGENT_DIRS: dir_count=%d", len(dirs or []))
        _agent_class, _llm_clients = None, {}
        return None

    klass, extra = candidates[0], candidates[1:]
    if extra:
        logger.warning(
            "one agent only: using agent_class=%s, ignored_count=%d",
            klass.__name__, len(extra),
        )

    _agent_class, _llm_clients = klass, _build_clients(klass, config or global_config())
    logger.info("agent loaded: agent_class=%s model_count=%d", klass.__name__, len(_llm_clients))
    _warn_if_chat_has_nothing()
    return klass


def _build_clients(klass: type, cfg: Config | None) -> dict[str, Any]:
    from mirobody.kernel.infra.config.llm import chat_entries

    loader = getattr(klass, "load_llm_clients", None)
    if not callable(loader) or not cfg:
        return {}
    # The chat entries `chat_default` and the setup page read, each with its
    # `model_env` applied: a model changed on the setup page is rebuilt here
    # (`reload_llm_clients`) without a restart.
    try:
        return loader(chat_entries()) or {}
    except Exception as e:
        logger.error("agent LLM clients failed to load: agent_class=%s error_type=%s", klass.__name__, type(e).__name__)
        return {}


def reload_llm_clients() -> int:
    """Rebuild the chat clients after a key or a local address changed (the
    first-run page), without restarting. Returns how many there are."""
    global _llm_clients
    if _agent_class is None:
        return 0
    _llm_clients = _build_clients(_agent_class, global_config())
    logger.info("agent LLM clients rebuilt: model_count=%d", len(_llm_clients))
    _warn_if_chat_has_nothing()
    return len(_llm_clients)


def _warn_if_chat_has_nothing() -> None:
    # The line an operator greps for when the chat page's list is empty: the
    # "agent loaded" line above it reads as healthy on its own (#413 posted
    # `agent loaded: agent_class=IronMAgent model_count=1` as proof that
    # nothing was wrong). Counts only; `chat_unavailable` has the names.
    if _agent_class is not None and chat_unavailable():
        logger.warning(
            "the chat page has no model to offer: agent_class=%s offered_count=%d",
            _agent_class.__name__, len(_llm_clients),
        )


#-----------------------------------------------------------------------------


def agent_class() -> type | None:
    return _agent_class


def agent_name() -> str:
    """The class name without its `Agent` suffix: what `th_messages.agent` records."""
    if _agent_class is None:
        return ""
    return _agent_class.__name__.removesuffix("Agent") or _agent_class.__name__


def new_agent(**kwargs) -> AbstractAgent | None:
    """A fresh agent instance for one turn, built on the `MODELS` /
    `PROMPTS` / `ALLOWED_TOOLS` / `DISALLOWED_TOOLS` settings plus `kwargs`."""
    if _agent_class is None:
        return None
    options: dict[str, Any] = {}
    cfg = global_config()
    if cfg:
        settings = cfg.get_agent_settings()
        if isinstance(settings, dict):
            options.update(settings)
    options.update(kwargs)
    return _agent_class(**options)


def llm_client(name: str) -> Any | None:
    return _llm_clients.get(name) if name else None


def llm_client_names() -> list[str]:
    return list(_llm_clients)


def available_models() -> list[str]:
    """The `/api/models` list: the entries whose key resolves RIGHT NOW, the
    default (`default_model`) first, the rest in config order.

    Unfiltered, this listed every configured entry (five models on a zero-key
    deployment) so the picker offered choices that could only fail at chat
    time. An entry appears only when its client was loaded AND it is ready
    (recomputed per call: removing a key hides its model on the next request;
    a key added on the setup page rebuilds the clients, `reload_llm_clients`,
    and one added to `.env` takes a restart).
    """
    if not _llm_clients:
        return []
    from mirobody.kernel.infra.config.llm import chat_entries, entry_ready

    entries = chat_entries()
    # `entry_ready`, the test `chat_default` and `mirobody doctor` use, and
    # not a key lookup of its own: with `GEMINI_API_KEY` set and
    # `GOOGLE_API_KEY` unset this returned [] while the router built a real
    # client (one key, two answers, twice), and a `local` entry whose
    # LOCAL_BASE_URL is unset would be offered and fail at chat time.
    names = [name for name, entry in entries.items() if name in _llm_clients and entry_ready(entry)]
    # The web client preselects the first entry, so the first is the default.
    from mirobody.kernel.infra.config.llm import default_model

    default = default_model()
    if default in names:
        names.remove(default)
        names.insert(0, default)
    return names


def chat_unavailable() -> str:
    """Why the chat page offers no model while one is set up, or "".

    The setup page said "The model is ready" from `chat_default`, which reads
    the MODELS table alone, while the chat page lists `available_models`,
    which also needs the agent to offer the entry. The two disagreed in #413
    twice: with no agent loaded, and with a replacement agent whose
    `load_llm_clients` offered only `deepseek` to a deployment holding a
    DashScope key. "" too when no model is set up at all: the setup page's
    `needed` says that, and it is not a fault.
    """
    from mirobody.kernel.infra.config.llm import chat_default, chat_entries, entry_ready

    if chat_default() is None or available_models():
        return ""
    if _agent_class is None:
        return ("No agent is loaded, so the chat page has no model to offer. The app's startup log "
                "says why: look for AGENT_DIRS or \"could not import an agent module\".")
    ready = [name for name, entry in chat_entries().items() if entry_ready(entry)]
    one = len(ready) == 1
    return (f"The chat page lists only the models the agent offers, and {_agent_class.__name__} offers "
            f"{', '.join(_llm_clients) or 'none'}. The {'model' if one else 'models'} set up here "
            f"({', '.join(ready)}) {'is' if one else 'are'} not among them: an agent chooses what it "
            f"offers in load_llm_clients.")


def model_labels(names: list[str]) -> dict[str, str]:
    """What a person knows each entry by: the model it runs ("qwen4-35b-a3b",
    not "local"), without an OpenRouter-style vendor prefix. When two entries
    run the same model, the entry's name tells them apart."""
    from mirobody.kernel.infra.config.llm import model_entries

    entries = model_entries()
    labels = {n: str((entries.get(n) or {}).get("model") or n).rsplit("/", 1)[-1] for n in names}
    counts: dict[str, int] = {}
    for label in labels.values():
        counts[label] = counts.get(label, 0) + 1
    return {n: f"{label} ({n})" if counts[label] > 1 else label for n, label in labels.items()}
