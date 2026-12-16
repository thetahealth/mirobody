"""The agent: one harness, on LangChain + deepagents.

`MirobodyAgent.generate_response` runs a turn: the chat model of the
requested `MODELS` entry, the four record tools an external MCP client also
sees (plus the harness's own filesystem tools, `ask_user` and the
`code_exec` calculator), a Postgres-backed virtual filesystem
that projects the person's uploads, library and health profile read-only, a
LangGraph checkpointer that holds the conversation per session, and the
middleware that keeps a turn bounded (model-call budget, tool-call cap, fault
containment, retry governance). Every moving part is inspectable and
self-hostable; this is what mirobody.ai runs.

There is deliberately ONE agent. A deployment that wants a different harness
replaces this class (see `registry.py`); it does not add a second one to
switch between. The MCP surface (`mirobody/mcp/`) is the seam for every other
agent runtime.
"""

import asyncio
import contextlib
import logging
import uuid
from typing import Any, TYPE_CHECKING
from collections.abc import AsyncGenerator

from langchain_core.exceptions import ModelRefusalError
from langchain_core.messages import BaseMessage
from langchain_core.tools import BaseTool

from .registry import llm_client, llm_client_names
from mirobody.kernel import query
from mirobody.kernel.series import offset_name, zone
from mirobody.kernel.ops import is_driver_exception
from mirobody.kernel.i18n import localize
from mirobody.kernel.req_ctx import get_req_ctx
from mirobody.kernel.infra.config import global_config, safe_read_cfg
from mirobody.kernel.infra.config.llm import chat_entries, default_model
from mirobody.kernel.infra.llm.answering import answering

from . import harness
from .errors import AgentError, ConfigError, client_safe_error, refusal_text
from .hitl import ASK_USER_INTERRUPT, ask_user, interrupt_block, pending_answer
from .knowledge import tools as medical_knowledge
from .models.clients import build_llm_clients, unavailable_reason
from .models.usage import usage_block
from .prompt import attachment_reminder, build_system_prompt, deployment_facts, question_language, turn_note
from .wire.blocks import ERROR, NOTICE, TEXT, USAGE
from .wire.stream import TokenUsageCallback, TurnStream
from .middleware import (
    GenotypeRowGuardMiddleware,
    GenotypeSafeSummarizationMiddleware,
    UniversalPromptCachingMiddleware,
)

if TYPE_CHECKING:
    from langchain_core.language_models import BaseChatModel

logger = logging.getLogger(__name__)


def _zone(name: str | None) -> str:
    """`name` when `kernel.series.zone` reads it (an IANA name, or a fixed
    offset spelled `UTC+08:00`), else the deployment's default zone, else
    UTC. A turn's zone arrives from a header, the request body or the
    profile: `CST` or `Etc/Unknown` failed every turn in the system prompt,
    and an offset the record tools read as +08:00 put the prompt's "now" in
    the default zone, a day boundary away from the tools' "today"."""
    from mirobody.kernel.infra.config import get_default_timezone

    for candidate in (name, get_default_timezone()):
        if not candidate:
            continue
        try:
            zone(candidate, strict=True)
        except ValueError:
            logger.warning("a time zone is not one the kernel reads; falling back")
            continue
        return offset_name(candidate) or candidate
    return "UTC"


def _route(model: str) -> Any:
    """The resolved route (`config.llm.RouteSpec`) of the chat entry `model`,
    or None when it is not one."""
    from mirobody.kernel.infra.config.llm import resolve_named

    return resolve_named(model) if model in chat_entries() else None


#: Default effort requested from chat endpoints that support native reasoning.
DEFAULT_THINKING = "medium"


def _latest_question(messages: list) -> str:
    """The text of the last user message, whichever form the list holds."""
    for message in reversed(messages or []):
        role = message.get("role") if isinstance(message, dict) else getattr(message, "type", "")
        if role in ("user", "human"):
            content = message.get("content") if isinstance(message, dict) else message.content
            return content if isinstance(content, str) else " ".join(
                b.get("text", "") for b in content or [] if isinstance(b, dict))
    return ""


def _calculator(disallowed_tools: list[str] | None, model: str) -> BaseTool | None:
    """The `code_exec` a turn with chat entry `model` gets, or None when
    `DISALLOWED_TOOLS` names it. Its engine follows where the model runs
    (`code_tool.calculator`); the prompt's computation section and the record
    tools' note follow the tool list, so neither names a calculator the model
    was not given, nor the wrong language."""
    from .code_tool import TOOL_NAME, calculator
    from .prompt import runs_locally

    if TOOL_NAME in (disallowed_tools or ()):
        return None
    return calculator(runs_locally(model))


def with_turn_note(messages: list, note: str) -> list:
    """`messages` with `note` just before the last one, the person's question.
    Before, not after: MiniCPM5-2B answers in the language of the last message
    it reads, and an English note after a Chinese question turned the answer
    English (2026-10-12). Matches the list's element type (BaseMessage or dict)."""
    if not note or not messages:
        return messages
    *earlier, question = messages
    if isinstance(question, BaseMessage):
        from langchain_core.messages import HumanMessage
        return [*earlier, HumanMessage(content=note), question]
    return [*earlier, {"role": "user", "content": note}, question]


class MirobodyAgent:

    def __init__(
        self,
        timezone: str | None = None,
        allowed_tools: list[str] | None = None,
        disallowed_tools: list[str] | None = None,
        prompt_templates: dict[str, str] = None,
        record_owner: str = "",
        may_write: bool = False,
        **kwargs
    ):
        self.record_owner = record_owner
        # Whether the asker may change the record this turn reads (the chat
        # layer resolves it per turn); an `ask_user` date is filed only then.
        self.may_write = may_write
        self.timezone = _zone(timezone)
        self.allowed_tools = allowed_tools
        self.disallowed_tools = disallowed_tools or []
        self.prompt_templates = prompt_templates
        # The persona name the prompt addresses the model by. Configurable so a
        # deployment can brand it; it is not an identifier anywhere else.
        self.agent_name = safe_read_cfg("AGENT_NAME") or "Mirobody"
        # With no entry ready, the first one, so the error a chat then raises
        # names a real entry and its missing key.
        self.default_model = default_model() or next(iter(chat_entries()), "")
        # Two layers, not interchangeable (see `_build_agent`). MODEL_CALL_LIMIT
        # is the real budget, counted in model calls by ModelCallBudgetMiddleware,
        # whose last call is made without tools so the model answers from what
        # it has. RECURSION_LIMIT is a raw LangGraph super-step
        # ceiling, a last-resort net for a runaway: it must sit above the call
        # budget or it fires first and hard-fails with GraphRecursionError.
        # Unset, `harness.recursion_limit_for` derives it from the built graph.
        self.model_call_limit = int(safe_read_cfg("MODEL_CALL_LIMIT") or 50)
        self.recursion_limit = int(safe_read_cfg("RECURSION_LIMIT") or 0) or None

    def _chat_model(self, requested: str | None) -> tuple[Any, str, str | None]:
        """The client of the `MODELS` entry this turn answers with: the one
        the request names when it is configured, else the default. Returns the
        client, that entry's name, and the notice to show when a named entry
        was not configured and the default answers instead."""
        name = requested or self.default_model
        client = llm_client(name)
        notice = None
        if client is None and requested:
            logger.warning("the requested model is not configured; using the default")
            name, client = self.default_model, llm_client(self.default_model)
            notice = f"Model '{requested}' is not configured. Using the default, '{name}'."
        if client is None:
            available = ", ".join(llm_client_names()) or "none"
            raise ConfigError(f"Model '{requested or name}' is not configured. Available models: {available}.")
        # An entry whose key or address is missing is a placeholder
        # (`build_llm_clients`); its reason names the variable to set.
        reason = unavailable_reason(client)
        if reason:
            logger.error("chat model unavailable: its key or address is not set")
            raise ConfigError(f"Model '{name}' cannot be used: {reason}")
        return client, name, notice

    async def _load_tools(self, user_id: str, session_id: str = "", model: str = "") -> list[BaseTool]:
        """The MCP tools as LangChain tools, bound to `user_id` and, so their
        rows carry citable rids, to the conversation. A tool that cannot be
        built is logged and left out by `load_global_tools`."""
        from .tool_loader import load_global_tools
        from .code_tool import COMPUTATION_NOTE

        code = _calculator(self.disallowed_tools, model)
        tools = await load_global_tools(
            user_id=user_id,
            allowed_tools=self.allowed_tools,
            disallowed_tools=self.disallowed_tools,
            session_id=session_id,
            result_note=COMPUTATION_NOTE if code else "",
        )
        return [*tools, code] if code else tools

    def _get_base_prompt(self, prompt_name: str) -> str:
        """The agent's own system prompt: the `PROMPTS` template named by the
        request, else the first configured one.

        This used to also fetch a prompt the user had saved under the same name
        and append it. Nothing in the shipped client could save one, and a
        health agent's system prompt is not a per-user preference: the
        reading workflow, the flag-against-printed-ranges rule and the
        no-diagnosis framing are the product, not a setting. One source now.
        """
        if self.prompt_templates:
            base_prompt = self.prompt_templates.get(prompt_name) or ""
            if base_prompt:
                return base_prompt
            for key, value in self.prompt_templates.items():
                if value:
                    logger.info("using the first configured prompt template")
                    return value
        raise AgentError("No prompt template is configured (check PROMPTS in config)")


    async def _turn_note(self, backend: Any, file_list: list[dict[str, Any]] | None, messages: list) -> str:
        """What a new turn's question is sent with: the attachments note, if
        any, then the time and the answer language (`turn_note`), in the
        question's language and last, so the words before the question are in
        it. Kept out of the system prompt so it and the tools stay a fixed prefix."""
        reminder = await attachment_reminder(backend, file_list)
        return "\n\n".join(p for p in (reminder, turn_note(self.timezone, _latest_question(messages))) if p)

    async def _build_system_prompt(
        self,
        base_prompt: str,
        user_id: str,
        tools: list,
        question: str = "",
        model: str = "",
        knowledge: dict[str, str] | None = None,
    ) -> str:
        """Build system prompt with tools, time, user context, health-profile core
        and where `model` and the document readers run."""
        from mirobody.user.profile import get_health_profile_core
        maxlen = int(safe_read_cfg("PROFILE_CORE_MAXLEN") or 2000)
        health_profile = await get_health_profile_core(user_id, maxlen) if user_id else None
        try:
            system_prompt = await build_system_prompt(
                base_prompt=base_prompt,
                langchain_tools=tools,
                agent_name=self.agent_name,
                record_owner=self.record_owner,
                timezone=self.timezone,
                health_profile=health_profile,
                tool_round_limit=self.model_call_limit,
                answer_language=question_language(question),
                knowledge=knowledge,
                deployment_facts=deployment_facts(model),
            )
            logger.info("Built system prompt successfully")
            return system_prompt
        except Exception as e:
            logger.error("system prompt failed to render: error_type=%s", type(e).__name__,
                         exc_info=not is_driver_exception(e))
            raise AgentError(
                f"The system prompt could not be rendered ({type(e).__name__}); check PROMPTS in the configuration."
            ) from e
    
    async def _build_backend(
        self, session_id: str, user_id: str, file_list: list[dict[str, Any]] | None = None,
        supports_file_block: bool = False, supports_image: bool = True,
    ) -> tuple[Any, list | None]:
        """Build the deepagents virtual filesystem.

        With a ``user_id``: a ``CompositeBackend`` of read-only PROJECTIONS over
        the tables that already own the data: there is no agent-filesystem
        table (see the comment below for how that changed):

          default        → StateBackend                    scratch, rw
          /memories/...  → ProfileBackend                   health profile, ro
          /uploads/...   → ThFilesBackend(scope='uploads')  this request's files, ro
          /library/...   → ThFilesBackend(scope='library')  file history, ro

        ``/uploads/`` and ``/library/`` project ``th_files`` directly (no byte
        copy; parsed text inlined for grep, bytes surfaced multimodally on
        read). Anonymous calls fall back to ``StateBackend``. Returns
        ``(backend, permissions)``.
        """
        if not user_id:
            from deepagents.backends import StateBackend
            return StateBackend(), None

        from .filesystem.files_backend import ThFilesBackend
        from .filesystem.profile_backend import ProfileBackend

        # Every mount is graph state or a read-only PROJECTION of the table
        # that owns the data; there is no agent-filesystem table. Mirroring
        # th_files into pointer rows gave truth a second home, which is how a
        # deleted health document kept answering.
        #   /            scratch space: StateBackend, checkpointed by LangGraph
        #   /memories/   health_user_profile_by_system (is_deleted = false)
        #   /uploads/    th_files, narrowed to THIS request's file_keys
        #   /library/    th_files (is_del = false), the rest of the history
        this_turn_keys = [str(f["file_key"]) for f in (file_list or [])
                          if isinstance(f, dict) and f.get("file_key")]

        # The names `attachment_reminder` announces to the model, so the mount
        # answers to exactly the paths the model was handed. Deriving them from
        # `th_files.file_name` instead would reintroduce the mid-turn rename race
        # (see `ThFilesBackend.__init__`). The `file_key` fallback mirrors the
        # reminder's (`attachment_reminder`, below): a request that carries no
        # `file_name` must still name the file the same way at both ends.
        this_turn_names = {str(f["file_key"]): str(f.get("file_name") or f.get("file_key") or "")
                           for f in (file_list or [])
                           if isinstance(f, dict) and f.get("file_key")}

        memory = ProfileBackend(user_id=user_id)
        uploads = ThFilesBackend(user_id=user_id, scope="uploads",
                                 file_keys=this_turn_keys,
                                 turn_names=this_turn_names,
                                 supports_file_block=supports_file_block,
                                 supports_image=supports_image)
        library = ThFilesBackend(user_id=user_id, scope="library",
                                 file_keys=this_turn_keys,
                                 supports_file_block=supports_file_block,
                                 supports_image=supports_image)

        routes = {
            "/memories/": memory,
            "/uploads/": uploads,
            "/library/": library,
        }
        # Every mount is a PROJECTION (a table, a directory the agent must not
        # edit), so `read_only_mounts` denies writes on all of them up front:
        # a refusal the model does not have to spend a tool call to discover.
        # The scratch root is graph state, not a table: it was a
        # PgFilesystemBackend(scope='workspace') row per file; LangGraph's
        # checkpointer already persists state per thread, so the table was
        # storing what the checkpointer stores.
        return harness.read_only_mounts(routes)


    def _create_stream_config(self, token_counter: Any, session_id: str = "") -> dict:
        """`thread_id` is what the checkpointer keys conversation state on. One
        session == one thread, so a resumed session continues its own history
        and a new session starts clean.

        `configurable` carried a `user_info` dict too. Nothing read it: the
        tools are bound to their caller at load time (`tool_loader`), and
        LangGraph does not put `configurable` into checkpoint metadata, so the
        bearer token it held was neither reaching a tool nor reaching Postgres.
        """
        config: dict[str, Any] = {"callbacks": [token_counter]}
        if self.recursion_limit:
            config["recursion_limit"] = self.recursion_limit
        if session_id:
            config["configurable"] = {"thread_id": session_id}
        return config

    #: Which LangChain transport package carries a non-text content block
    #: inside a ``ToolMessage``: the only shape ``read_file`` can deliver a
    #: PDF in. Keyed by module root, so it covers every client a package
    #: builds: ``langchain_openai`` is ChatOpenAI, AzureChatOpenAI, the
    #: OpenRouter client (ChatOpenAI + base_url) and our ReasoningChatOpenAI
    #: subclass alike, because they all speak Chat Completions.
    _TOOL_MESSAGE_CARRIES_FILES = {
        "langchain_anthropic": True,        # document block inside tool_result
        "langchain_google_genai": True,     # inline_data Part
        "langchain_google_vertexai": True,
        "langchain_openai": False,          # Chat Completions, see below
    }

    def _supports_file_block(self, llm_client: Any) -> bool:
        """Whether THIS TRANSPORT can carry a PDF inside a ``ToolMessage``.

        Not "can this model read a PDF". That is what ``model.profile``
        (``pdf_tool_message`` / ``pdf_inputs``) answers, and it is the wrong
        question: the two are independent, and asking the model is what
        produced these, measured 2026-09-10 with a PDF attached to a question:

            claude-sonnet via OpenRouter → 400 tool messages must include a
                                               non-empty string tool_call_id
            gpt-5.6-terra via OpenAI     → 400 Invalid value: 'file'. Supported
                                               values are: 'text', 'refusal',
                                               'image_url', and 'input_audio'

        Both models genuinely read PDFs (one over Anthropic's native API, the
        other over the Responses API) and neither of those is the endpoint
        this client is talking to. Meanwhile qwen and deepseek were fine, for
        the accidental reason that their profile is ``None``: they took the
        extracted-text path, which works. So the profile got the answer wrong
        in both directions, and the price was a 400 shown to a user who had
        simply attached a report.

        The transport is decided by the client's class, which is what
        ``build_chat_model`` picks from ``llm_type``, so this reads the same
        configuration, one step later and without a second table to keep in
        step.

        **A profile may only narrow, never widen.** The first version of this
        let a non-None ``profile["pdf_tool_message"]`` answer outright, as an
        escape hatch for a gateway that does accept the block, and the 400 it
        was written to end came straight back, because that merged dict has
        three origins and two of them are statements about the MODEL:

        * LangChain's own bundled profile (models.dev). `gpt-5.6-terra` carries
          ``pdf_tool_message: True`` there and still answers `400 Invalid
          value: 'file'` on Chat Completions;
        * the entry's ``supports_pdf`` boolean, which used to write this field
          too (`clients._profile_override`: fixed there as well);
        * an explicit ``profile:`` dict, the only one of the three that is
          about the wire.

        Nothing here can tell them apart, so none of them may GRANT. A ``False``
        may still veto, because being wrong in that direction costs a PDF read
        as extracted text (which works) instead of a 400 shown to a user who
        attached a report. A gateway that genuinely carries the block is a fact
        about a TRANSPORT, so it belongs in ``_TOOL_MESSAGE_CARRIES_FILES``.
        """
        vetoed = (getattr(llm_client, "profile", None) or {}).get("pdf_tool_message") is False

        roots = {base.__module__.split(".")[0] for base in type(llm_client).__mro__}
        for package, carries in self._TOOL_MESSAGE_CARRIES_FILES.items():
            if package in roots:
                carries = carries and not vetoed
                logger.info(f"file-block support: pdf={carries} (transport={package})")  # phi: ok a bool and a package name
                return carries
        # An unrecognised transport serves extracted text: a PDF that reads as
        # text is worse than a native file block, and better than a 400.
        logger.info(f"file-block support: pdf=False (unrecognised transport {type(llm_client).__name__})")
        return False

    def _supports_image(self, client: Any, model: str) -> bool:
        """Whether this turn's model, the `MODELS` entry `model` that
        `_chat_model` picked, is sent an image, or its OCR text.

        A profile or entry `false` is final; a local entry asks its server,
        because the entry names the model it was written for and a text-only
        one may be running instead (MiniCPM5-2B answered an image block with
        "image input is not supported"). It asks afresh each turn, and a
        server that does not say gets the OCR text, which every model reads:
        an unknown cached before the model loaded sent a photo to MiniCPM5-2B
        and the turn failed (2026-10-13).
        """
        if (getattr(client, "profile", None) or {}).get("image_inputs") is False:
            return False
        from mirobody.kernel.infra.config.served import sees, served_vision

        spec = _route(model)
        if spec is None:
            return True
        if spec.supports_image is not False and spec.base_url_env and spec.base_url:
            return served_vision(spec.base_url, spec.model, api_key=spec.key, fresh=True) is True
        return sees(spec)

    def _fit_window(self, client: Any, model: str) -> Any:
        """`client`, its input window no larger than what this turn's server
        holds: its context less the reply and `_CONTEXT_MARGIN`. One `local`
        entry answers for the GPU preset (64k) and the CPU one (32k: an 8-bit
        KV cache reads a prompt at a quarter of the speed on x86), so the
        server, not the entry, says how much fits. A copy: the next turn asks
        again, and a server restarted with another preset is followed."""
        from mirobody.kernel.infra.config.served import served_context

        profile = getattr(client, "profile", None) or {}
        window = profile.get("max_input_tokens")
        spec = _route(model)
        if not isinstance(window, int) or spec is None or not (spec.base_url_env and spec.base_url):
            return client
        context = served_context(spec.base_url, spec.model, api_key=spec.key)
        if not context:
            return client
        reply = int((chat_entries().get(model) or {}).get("max_tokens") or 0)
        fits = max(context - reply - self._CONTEXT_MARGIN, context // 2)
        if fits >= window:
            return client
        logger.info("input window %d -> %d tokens: the server holds %d", window, fits, context)  # phi: ok token counts
        return client.model_copy(update={"profile": {**profile, "max_input_tokens": fits}})

    def _still_loading(self, model: str) -> bool:
        """Whether `model` runs on a local model server whose router is still
        downloading or loading it (`served.served_status`). A question sent
        then waits for the load with no sign of life: 14 minutes, measured on
        a 4-core CPU on the first start (2026-10-07). An `unloaded` model is
        left to the request, which is what starts its load."""
        from mirobody.kernel.infra.config.served import still_loading

        return still_loading(_route(model))

    #: Tokens a local server's context keeps free beside the input window and
    #: the reply: the chat template, and a short utility call in the other slot.
    _CONTEXT_MARGIN = 2048

    #: How many times ONE call (same tool, same normalised arguments) may run in
    #: a turn before `RetryGovernanceMiddleware` refuses it. Two, because the
    #: honest reason to repeat a call is a transient failure, and a third
    #: attempt after two transients is a loop, not persistence.
    _RETRY_LIMIT = 2
    #: How many times the health-data tool may run in one turn regardless of
    #: arguments. Twelve is generous for "catalogue, then four indicators, then
    #: a trend" and still bounded; `exit_behavior="continue"` lets the model
    #: write its answer from what it already has rather than ending the turn.
    _QUERY_CALL_LIMIT = 12
    #: Native tools hidden from the model via the harness profile's
    #: ``excluded_tools``: the agent reads the person's files and never changes
    #: them. Every mount is read-only, so `write_file` and `edit_file` could only
    #: reach the scratch root, which no one sees; across the 570 answers of the
    #: 2026-10-10 evaluation no model called either, and their schemas were 1.8k
    #: of the 19k characters of tool definitions. ``delete`` is listed by name
    #: because the capability probe runs against ``CompositeBackend``, which has it.
    _EXCLUDED_NATIVE_TOOLS = frozenset({"delete", "write_file", "edit_file", "execute"})

    async def _build_agent(
        self,
        session_id: str,
        user_id: str,
        llm_client: "BaseChatModel",
        system_prompt: str,
        tools: list[BaseTool],
        file_list: list[dict[str, Any]] | None = None,
        supports_file_block: bool = False,
        supports_image: bool = True,
        language: str = "",
    ) -> tuple[Any, Any]:
        """The compiled graph and the backend it reads through. `language` is
        the asker's, for a sentence the harness says itself."""
        try:
            # Build the deepagents virtual filesystem (CompositeBackend). User
            # uploads + history are auto-mounted at /uploads/ and /library/ as
            # live th_files projections: the agent reads them with the native
            # read_file tool (multimodal for pdf/image/…). No custom file MCP
            # tools, no external sandbox.
            backend, permissions = await self._build_backend(
                session_id, user_id, file_list, supports_file_block=supports_file_block,
                supports_image=supports_image,
            )

            # The stack itself (fault containment → retry governance → invalid-call
            # repair → empty-answer repair → model-call budget → per-tool caps)
            # is `harness.standard_middleware`; calculation is an ordinary tool.

            # What this agent adds at the tail: the genotype guard and, last so
            # its decision wins, cross-provider prompt caching. The genotype-safe
            # summarisation takes the place of deepagents' own, which runs
            # before the stack (a middleware of the same name replaces it).
            genotype_guard = GenotypeRowGuardMiddleware()
            tail: list[Any] = [
                GenotypeSafeSummarizationMiddleware(llm_client, backend, genotype_guard),
                genotype_guard,
                UniversalPromptCachingMiddleware(ttl="5m", unsupported_model_behavior="ignore")
            ]
            if not supports_image:
                from .middleware import NoVisionReadMiddleware
                tail.insert(0, NoVisionReadMiddleware())

            tool_call_limits = {
                query.TOOL_NAME: self._QUERY_CALL_LIMIT,
                **{t.name: medical_knowledge.CALL_LIMITS[t.name]
                   for t in tools if t.name in medical_knowledge.CALL_LIMITS},
            }
            if any(t.name == "code_exec" for t in tools):
                tool_call_limits["code_exec"] = 8
            middleware = harness.standard_middleware(
                retry_limit=self._RETRY_LIMIT,
                model_call_limit=self.model_call_limit,
                # A cap on ONE tool rather than on the loop: the health-data tool
                # is the one a confused model can spin on.
                tool_call_limits=tool_call_limits,
                tail=tail,
                language=language,
            )

            # Conversation memory. With a checkpointer, LangGraph holds the real
            # message objects per `thread_id` (= session_id) and the caller hands
            # in ONLY the new turn. None (dependency or DB unavailable) degrades
            # to a stateless turn rather than a failure; see checkpointer.py.
            from .checkpointer import get_checkpointer

            agent = harness.assemble(
                model=llm_client,
                # Agent-only tool (hitl.py): the chat channel's "which date?"
                # question; the answer is applied on resume, in generate_response.
                # Never in the MCP tool directory: an MCP client has no widget
                # to answer ask_user with.
                tools=[*tools, ask_user],
                system_prompt=system_prompt,
                backend=backend,
                permissions=permissions,
                middleware=middleware,
                checkpointer=await get_checkpointer(),
                interrupt_on=ASK_USER_INTERRUPT,
                recursion_limit=self.recursion_limit,
                model_call_limit=self.model_call_limit,
                excluded_native_tools=self._EXCLUDED_NATIVE_TOOLS,
            )

            logger.info(f"Agent built successfully for session: {session_id}")
            return agent, backend

        except AgentError:
            raise
        except Exception as e:
            logger.error("agent build failed: error_type=%s", type(e).__name__,
                         exc_info=not is_driver_exception(e))
            raise AgentError(f"The agent could not be built ({type(e).__name__}).") from e

    async def _stream_agent_response(
        self,
        agent: Any,
        messages: list[dict[str, Any]] | list[BaseMessage],
        config: dict,
        resume: str | None = None,
        presentation: TurnStream | None = None,
        language: str = "",
    ) -> AsyncGenerator[dict[str, Any], None]:
        """Stream one run of the graph as `wire.blocks`.

        `resume` is the user's answer to an open `ask_user` question: the
        thread is paused on that interrupt, so the answer goes in as the
        tool's result (`Command(resume=...)`) instead of as a new message.
        `language` is the asker's, for a sentence the harness says itself.
        """
        logger.info("Starting agent stream")
        trace_id = get_req_ctx("trace_id") or str(uuid.uuid4())
        presentation = presentation if presentation is not None else TurnStream()
        if resume is not None:
            from langgraph.types import Command
            graph_input: Any = Command(resume={"decisions": [{"type": "respond", "message": resume}]})
        else:
            graph_input = {"messages": messages}

        try:
            # No `subgraphs=True`: the graph has none (`harness.assemble`
            # disables the general-purpose subagent and passes `subagents=[]`).
            async for stream_type, stream_event in agent.astream(
                graph_input, stream_mode=["messages", "updates", "custom"], config=config,
            ):
                # An `ask_user` call: the middleware paused the graph after the
                # model step. Hand the pending question to the client and end
                # the turn; the next user message resumes this thread.
                if stream_type == "updates" and isinstance(stream_event, dict) and "__interrupt__" in stream_event:
                    pending = interrupt_block(stream_event["__interrupt__"])
                    if pending:
                        yield pending
                    return
                for block in presentation.blocks(stream_type, stream_event, trace_id=trace_id):
                    yield block

            logger.info("agent stream completed")

        except AgentError as e:
            # Raised by our own middleware (a model that keeps sending malformed
            # calls): its message is ours, and says more than a type name.
            logger.error("agent stream stopped: error_type=%s", type(e).__name__)
            yield {"type": ERROR, "message": str(e)}

        except ModelRefusalError as e:
            # A refusal is the model's answer, not a failure of the service.
            # The harness's own middleware answers one inside the graph; this
            # is for a refusal raised past it (langchain's middleware in a
            # stack it did not replace), which the handler below would report
            # as an internal error.
            logger.info("the model declined to answer")
            yield {"type": TEXT, "text": refusal_text(e) or localize("model_declined", language or "en", module="chat")}

        except Exception as e:
            # Type name only, in the log and to the client: provider error bodies
            # echo prompts, driver errors echo statements, and both were reaching
            # the browser and the chat history through str(e).
            logger.error("agent streaming error: error_type=%s", type(e).__name__, exc_info=not is_driver_exception(e))
            detail = client_safe_error(e)
            # A connect failure names neither the unreachable host nor the way
            # out. Connection-shaped errors get the pointer the docs already
            # carry: openrouter.ai is unreachable from some networks, and the
            # DashScope gateway is the documented drop-in fallback.
            if "connect" in type(e).__name__.lower():
                detail += (
                    " The model provider's endpoint may be unreachable from "
                    "this network; see the DashScope fallback in config.yaml."
                )
            yield {"type": ERROR, "message": detail}

    async def generate_response(
        self,
        user_id: str,
        messages: list[dict[str, Any]] | list[BaseMessage],
        session_id: str = "",
        file_list: list[dict[str, Any]] | None = None,
        provider: str | None = None,
        prompt_name: str = "",
        language: str = "",
        **kwargs
    ) -> AsyncGenerator[dict[str, Any], None]:
        """One turn, as `wire.blocks` (`registry.AbstractAgent`). `provider` is
        the request's field of that name: the `MODELS` entry to answer with,
        the default when empty. `language` is the asker's, for a sentence the
        harness says itself."""
        if not messages:
            yield {"type": ERROR, "message": "Empty message"}
            return

        if not user_id:
            yield {"type": ERROR, "message": "User ID is required"}
            return

        logger.info("agent request: session_id=%s model=%s message_count=%d", session_id, provider, len(messages))

        # Closed when the turn ends however it ends: an answer still marked
        # live would hold every side request to its model for `ANSWER_WAIT_SEC`.
        live = contextlib.ExitStack()
        try:
            llm_client, model, notice = self._chat_model(provider)
            # Before the first await, so the title this turn spawned waits
            # for the answer rather than sharing the model with it.
            live.enter_context(answering(_route(model)))
            if notice:
                # The SYSTEM speaking, not the model. On the reasoning channel
                # it was indistinguishable from the model's own trace.
                yield {"type": NOTICE, "message": notice}
            if await asyncio.to_thread(self._still_loading, model):
                logger.info("chat model still loading; answered without it: session_id=%s", session_id)
                yield {"type": TEXT, "text": localize("local_model_loading", language or "en", module="chat")}
                return
            model_name = getattr(llm_client, "model_name", None) or getattr(llm_client, "model", "Unknown")

            # Uploads reach the agent as FILES, never as message payload:
            # `_build_backend` projects them into /uploads/ by file_key
            # (ThFilesBackend over th_files, no byte copy) and the prompt tells
            # the model to read_file them on demand.
            loaded_tools = await self._load_tools(user_id, session_id, model)
            scopes = medical_knowledge.scopes() if any(t.name == medical_knowledge.SEARCH for t in loaded_tools) else []
            system_prompt = await self._build_system_prompt(
                self._get_base_prompt(prompt_name), user_id, loaded_tools, _latest_question(messages), model,
                knowledge={s: medical_knowledge.SCOPES[s] for s in scopes})

            supports_file_block = self._supports_file_block(llm_client)
            supports_image = await asyncio.to_thread(self._supports_image, llm_client, model)
            llm_client = await asyncio.to_thread(self._fit_window, llm_client, model)

            agent, backend = await self._build_agent(
                session_id=session_id,
                user_id=user_id,
                llm_client=llm_client,
                system_prompt=system_prompt,
                tools=loaded_tools,
                file_list=file_list,
                supports_file_block=supports_file_block,
                supports_image=supports_image,
                language=language,
            )

            token_counter = TokenUsageCallback()
            presentation = TurnStream()
            stream_config = self._create_stream_config(token_counter, session_id)

            # A thread paused on `ask_user` takes this message as the answer;
            # the attachment note belongs to a NEW turn only.
            final_messages = messages
            resume = await pending_answer(agent, stream_config, messages, user_id, may_write=self.may_write)
            if resume is None:
                # The turn's note (time, answer language, attachments) is a
                # message of this turn, not part of the cached system prompt.
                final_messages = with_turn_note(final_messages, await self._turn_note(backend, file_list, messages))

            async for event in self._stream_agent_response(
                agent=agent,
                messages=final_messages,
                config=stream_config,
                resume=resume,
                presentation=presentation,
                language=language,
            ):
                yield event

            usage = usage_block(token_counter.usage, model_name) or {"type": USAGE, "model": model_name}
            usage["context"] = token_counter.context(presentation, llm_client)
            yield usage

        except AgentError as e:
            # An AgentError's message is ours (configuration, no model…) and
            # safe to show; anything else is reported by type only.
            logger.error("agent error: error_type=%s", type(e).__name__)
            yield {"type": ERROR, "message": str(e)}

        except Exception as e:
            logger.error("Unexpected error: error_type=%s", type(e).__name__, exc_info=not is_driver_exception(e))
            yield {"type": ERROR, "message": client_safe_error(e)}

        finally:
            live.close()

    @classmethod
    def load_llm_clients(cls, llm_client_config: dict[str, Any]) -> dict[str, Any]:
        """The registry's hook: one chat model per `MODELS` entry, each thinking
        at `AGENT_THINKING` (medium unless configured) between its tool calls."""
        thinking = safe_read_cfg("AGENT_THINKING") or DEFAULT_THINKING
        clients = build_llm_clients(llm_client_config, owner=cls.__name__, thinking=thinking, require_thinking=True)
        # The registry calls this at startup, the one hook this class gets
        # there: probing now puts the reason a local model computes in
        # JavaScript in the boot log, and no turn waits on the probe (it can
        # take a `docker` CLI call). Cached, so a key changed on the setup page
        # does not repeat it; a local model added there is probed then.
        from .code_tool import TOOL_NAME, executor_ready
        from .prompt import runs_locally

        cfg = global_config()
        disallowed = (cfg.get_agent_settings() if cfg else {}).get("disallowed_tools") or ()
        if TOOL_NAME not in disallowed and any(runs_locally(name) for name in llm_client_config):
            executor_ready()
        return clients
