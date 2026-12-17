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


def _binds(signature: inspect.Signature, args: range, kwargs: dict[str, int], *, partial: bool) -> bool:
    try:
        (signature.bind_partial if partial else signature.bind)(*args, **kwargs)
    except TypeError:
        return False
    return True


def refused(ours: Callable, theirs: Callable) -> list[str]:
    """The upstream parameters `ours` cannot receive, in each way upstream's
    signature lets a caller pass them: by position (with the ones before it)
    and by keyword. Each way is tried alone (`Signature.bind_partial`) and
    in every complete call upstream allows, the parameters before a prefix
    by position and every other required one by keyword (`Signature.bind`);
    one of those must bind. Counting a `**kwargs` as a place for an extra
    positional, the check passed an override that a positional call then
    refused; tried alone, `ours(self, renamed, **kwargs)` over
    `theirs(self, backend)` took `backend=` into `**kwargs`, and the call
    then failed for want of `renamed`."""
    mine = inspect.signature(ours)
    params = [p for p in inspect.signature(theirs).parameters.values()
              if p.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)]
    positional = sum(p.kind in _POSITIONAL for p in params)
    required = [i for i, p in enumerate(params) if p.default is inspect.Parameter.empty]

    def complete(index: int, by_position: bool) -> list[tuple[range, dict[str, int]]]:
        prefixes = range(index + 1, positional + 1) if by_position else range(min(index, positional) + 1)
        calls = []
        for n in prefixes:
            rest = [j for j in required if j >= n and j != index]
            if any(params[j].kind is inspect.Parameter.POSITIONAL_ONLY for j in rest):
                continue
            named = {params[j].name: j for j in rest}
            calls.append((range(n), named if by_position else {params[index].name: index, **named}))
        return calls

    missing = []
    for index, param in enumerate(params):
        ways = []
        if param.kind in _POSITIONAL:
            ways.append(((range(index + 1), {}), complete(index, True)))
        # A method's receiver is bound, never passed by keyword.
        receiver = index == 0 and param.name in ("self", "cls")
        if param.kind is not inspect.Parameter.POSITIONAL_ONLY and not receiver:
            before = sum(p.kind is inspect.Parameter.POSITIONAL_ONLY for p in params[:index])
            ways.append(((range(before), {param.name: index}), complete(index, False)))
        for (args, kwargs), calls in ways:
            if not _binds(mine, args, kwargs, partial=True) or not any(
                    _binds(mine, a, k, partial=False) for a, k in calls):
                missing.append(param.name)
                break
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
    def keywords_only(self, **kwargs): ...

    assert refused(fixed_signature, upstream) == ["create"]
    assert refused(passes_the_rest, upstream) == []
    # Upstream may pass these by keyword, and a renamed parameter takes them
    # by position only; a bare `**kwargs` takes them by keyword only.
    assert refused(renamed_positional, upstream) == ["backend", "messages", "session_id"]
    assert refused(keywords_only, upstream) == ["backend", "messages", "session_id"]


def test_the_check_refuses_a_required_parameter_upstream_never_passes():
    """`backend=` fits the `**kwargs`, and the call then lacks `renamed`."""

    def upstream(self, backend): ...
    def renamed_required(self, renamed, **kwargs): ...
    def renamed_optional(self, renamed=None, **kwargs): ...

    with pytest.raises(TypeError):
        renamed_required(None, backend=1)
    assert refused(renamed_required, upstream) == ["backend"]
    assert refused(renamed_optional, upstream) == []


#: Private upstream names imported by name. An import at module top fails
#: loudly at import; these are imported where they are used, so losing one
#: would surface only on the path that reaches it.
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


@pytest.mark.parametrize("error", [NotImplementedError, RuntimeError])
def test_a_model_whose_provider_cannot_be_read_builds_or_fails_as_deepagents_does(error):
    """deepagents reads the key through the model's `_get_ls_params` when it
    builds, and catches three exception types. The harness caught every type
    and logged that the build went on, then deepagents read it again and the
    build stopped there. One of the three is a model with no key, and the
    graph builds; any other stops the build with the model's own error."""
    from deepagents.backends import StateBackend
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage

    from mirobody.agent import harness

    class _Model(GenericFakeChatModel):
        def _get_ls_params(self, stop=None, **kwargs):
            raise error("no provider here")

    model = _Model(messages=iter([AIMessage(content="done")]))
    if error is RuntimeError:
        with pytest.raises(RuntimeError, match="no provider here"):
            harness.assemble(model=model, tools=[], system_prompt="x", backend=StateBackend())
        return
    assert harness.provider_key(model) is None
    assert harness.assemble(model=model, tools=[], system_prompt="x", backend=StateBackend()) is not None
