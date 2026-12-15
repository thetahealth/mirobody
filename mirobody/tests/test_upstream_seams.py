"""Every private upstream method the agent overrides still takes what upstream passes.

The agent subclasses deepagents and langchain classes and overrides methods
whose names start with an underscore: upstream may change them in any release.
deepagents 0.7.48 began passing `create=` to `_offload_to_backend`; the
override had a fixed signature, so every fresh install raised TypeError the
first time a long conversation needed a summary, and nothing said why until a
test happened to reach that path.

This compares signatures instead of waiting for a call: for each override, the
upstream method's parameters must all be accepted. The overrides are found by
walking the package, so a new one is covered without being listed here.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
from collections.abc import Callable, Iterator

import pytest

pytest.importorskip("deepagents", reason="the agent layer needs the [agent] extra")

import mirobody.agent
from mirobody.agent.models.clients import reasoning_chat_openai

_POSITIONAL = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)


def _function(attr: object) -> Callable | None:
    if isinstance(attr, staticmethod | classmethod):
        attr = attr.__func__
    return attr if inspect.isfunction(attr) else None


def _agent_classes() -> Iterator[type]:
    for info in pkgutil.walk_packages(mirobody.agent.__path__, "mirobody.agent."):
        module = importlib.import_module(info.name)
        for obj in vars(module).values():
            if inspect.isclass(obj) and obj.__module__ == module.__name__:
                yield obj
    # Built inside a function, so the walk above does not see it.
    yield reasoning_chat_openai()


def _seams() -> list[tuple[str, Callable, Callable]]:
    """(label, our override, the upstream method it replaces)."""
    found = []
    for cls in _agent_classes():
        for name, attr in vars(cls).items():
            ours = _function(attr)
            if ours is None or not name.startswith("_") or name.startswith("__"):
                continue
            for base in cls.__mro__[1:]:
                theirs = _function(vars(base).get(name))
                if theirs is None:
                    continue
                if not base.__module__.startswith("mirobody."):
                    found.append((f"{cls.__name__}.{name} over {base.__module__}.{base.__name__}", ours, theirs))
                break
    return found


def refused(ours: Callable, theirs: Callable) -> list[str]:
    """The upstream parameters `ours` cannot receive."""
    mine = inspect.signature(ours).parameters
    takes_any_positional = any(p.kind is p.VAR_POSITIONAL for p in mine.values())
    takes_any_keyword = any(p.kind is p.VAR_KEYWORD for p in mine.values())
    my_positional = sum(p.kind in _POSITIONAL for p in mine.values())

    missing = []
    for index, param in enumerate(inspect.signature(theirs).parameters.values()):
        if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD) or param.name in mine:
            continue
        if param.kind is param.KEYWORD_ONLY:
            if not takes_any_keyword:
                missing.append(param.name)
        # A positional parameter under another name is still received by position.
        elif index >= my_positional and not takes_any_positional and not takes_any_keyword:
            missing.append(param.name)
    return missing


SEAMS = _seams()


def test_the_walk_finds_the_overrides():
    """An import that failed quietly would leave nothing to compare."""
    labels = [label for label, _, _ in SEAMS]
    assert len(SEAMS) >= 10, labels
    assert any(label.startswith("GenotypeSafeSummarizationMiddleware._aoffload_to_backend") for label in labels)
    assert any(label.startswith("ReasoningChatOpenAI._get_request_payload") for label in labels)


@pytest.mark.parametrize(("label", "ours", "theirs"), SEAMS, ids=[label for label, _, _ in SEAMS])
def test_an_override_takes_every_upstream_parameter(label, ours, theirs):
    missing = refused(ours, theirs)
    assert not missing, (
        f"{label}: upstream passes {missing}, which the override does not accept. "
        "Add the parameters, or pass the rest through with **kwargs."
    )


def test_the_check_refuses_the_signature_that_broke():
    """The 0.7.48 failure, reduced: upstream gained a keyword the override lacked."""

    def upstream(self, backend, messages, session_id, *, create=False): ...
    def fixed_signature(self, backend, messages, session_id): ...
    def passes_the_rest(self, backend, messages, session_id, **kwargs): ...
    def renamed_positional(self, b, m, s, *, create=False): ...

    assert refused(fixed_signature, upstream) == ["create"]
    assert refused(passes_the_rest, upstream) == []
    assert refused(renamed_positional, upstream) == []


#: Private upstream names imported by name. An import at module top fails
#: loudly; `get_model_provider` is imported inside a try, and losing it would
#: only log a warning while the harness profile went to the wrong key.
PRIVATE_IMPORTS = (
    ("deepagents._models", "get_model_provider"),
    ("deepagents.backends.utils", "_EXTENSION_TO_FILE_TYPE"),
    ("deepagents.backends.utils", "_VIDEO_EXTRA_EXTENSIONS"),
    ("langchain.agents.middleware.summarization", "_summary_config"),
)


@pytest.mark.parametrize(("module", "name"), PRIVATE_IMPORTS)
def test_a_private_upstream_name_is_still_there(module, name):
    assert hasattr(importlib.import_module(module), name), f"{module}.{name} is gone; find what replaced it"


def test_the_model_is_not_offered_delegation():
    """Both halves of the no-subagent configuration took effect: the profile
    went to the key deepagents resolves for this model, so the model is never
    offered `task`, nor a native tool the harness excluded. With the profile
    under another key both come back, and nothing else says so."""
    from deepagents.backends import StateBackend
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage

    from mirobody.agent import harness

    offered: set[str] = set()

    class _Model(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            offered.update(getattr(tool, "name", None) or tool["name"] for tool in tools)
            return self

    model = _Model(messages=iter([AIMessage(content="done")]))
    assert harness.provider_key(model), "no key to register the harness profile under"
    graph = harness.assemble(model=model, tools=[], system_prompt="x", backend=StateBackend(),
                             excluded_native_tools=("execute",))
    graph.invoke({"messages": [{"role": "user", "content": "hi"}]})
    assert "read_file" in offered, offered
    assert not {"task", "execute"} & offered, offered


def test_a_model_whose_provider_cannot_be_read_still_builds():
    """deepagents reads the key through the model's `_get_ls_params` and
    catches three exception types; a wrapper raising anything else is a
    model with no key, logged, and the build goes on."""
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage

    from mirobody.agent import harness

    class _Model(GenericFakeChatModel):
        def _get_ls_params(self, stop=None, **kwargs):
            raise RuntimeError("no provider here")

    model = _Model(messages=iter([AIMessage(content="done")]))
    assert harness.provider_key(model) is None
    assert harness.disable_general_purpose_subagent(model) is None
