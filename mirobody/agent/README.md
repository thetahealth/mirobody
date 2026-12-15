# The agent

One agent ships here: **`MirobodyAgent`** ([`agent.py`](./agent.py)), built on
[deepagents](https://github.com/langchain-ai/deepagents) (`create_deep_agent`)
and its middleware stack. It is the reference implementation of mirobody's answer
layer — the demonstration that the data model (the catalogue, the day, the
envelope) is what an AI agent needs — and it is the only one, on purpose.

What a turn has:

| Piece | Where | What it does |
| --- | --- | --- |
| tools | [`tools/`](./tools/) via [`tool_loader.py`](./tool_loader.py) | the four record tools, each schema passed through verbatim, the same ones an MCP client sees over `/mcp`; the three terminology tools stay MCP-only (`tool_loader._MCP_ONLY_TOOLS`) |
| virtual filesystem | [`filesystem/`](./filesystem/) — `backend.py`, `files_backend.py`, `profile_backend.py` | `/uploads`, `/library`, `/memories` — read-only projections of the tables that own the data |
| computation | [`code_tool.py`](./code_tool.py), [`js_sandbox.py`](./js_sandbox.py), [`python_sandbox.py`](./python_sandbox.py) | original record artifacts → `code_exec`: in-process JavaScript for a cloud model, local Python for a local model when a Docker daemon answered at startup (`code_tool.calculator`) |
| memory | [`checkpointer.py`](./checkpointer.py) | LangGraph Postgres checkpointer, one thread per asker and session (`thread_for`) |
| governance | [`middleware/`](./middleware/) | fault containment, retry refusal keyed on the envelope, prompt caching; plus the model-call and tool-call budgets |
| one question | [`hitl.py`](./hitl.py) | `ask_user`, the human-in-the-loop interrupt (never an MCP tool) |
| prompt | [`prompts/mirobody.jinja`](./prompts/mirobody.jinja), [`prompt.py`](./prompt.py) | names only tools the harness provides — the local suite fails otherwise |
| wire | [`wire/`](./wire/), [`chat/`](./chat/) | LangGraph events → the blocks below; sessions, messages, SSE |

Adding capability means adding a **tool**, not another agent.

## Configuration

One agent, so the keys carry no agent-name suffix (`config.yaml`):

```yaml
MODELS:            # the model picker: one LangChain chat model per entry
  claude-sonnet:
    llm_type: openai
    api_key: OPENROUTER_API_KEY     # the config/env key that holds the secret
    base_url: https://openrouter.ai/api/v1
    model: anthropic/claude-sonnet-5.5
PROMPTS:
  - agent/prompts/mirobody.jinja   # path, or path@name; the first is the default
ALLOWED_TOOLS:        # whitelist, or
DISALLOWED_TOOLS:     # blacklist (`code_exec` here hides the calculator)
DEFAULT_MODEL:     # used when ready; else the first entry whose key is present
AGENT_NAME:           # the persona name in the prompt; default "Mirobody"
```

`/api/models` lists the `MODELS` entries the agent offers (`load_llm_clients`)
whose key resolves, as bare names, the default first
(`kernel.infra.config.llm.default_model`, which `mirobody doctor --probe` tests too).
A chat request picks one with `provider`. When a model is set up but the agent
offers none of the ready entries, the list is empty: the startup log says
`the chat page has no model to offer`, and the setup page answers with the
reason instead of "The model is ready" (#413).

A cloud model's calculation runs in process and needs no setup; a local
model's runs in Python when a Docker daemon answers. Both engines, the limits
and the opt-in Compose connection are in [Calculation in chat](../../docs/python-analysis.md).
The `eval` tool bridge (PTC) and per-model language settings are gone: where
the model runs decides the language. Existing query views still provide their
built-in statistics.

## Replacing the agent

There is no switching between agents and no second slot. Replacement comes
from two places ([`registry.py`](./registry.py)): an installed package that
declares a `mirobody.agents` entry point is looked at first, then the
`AGENT_DIRS` directories in order; the first class that defines
`generate_response` becomes the agent for the process. A deployment that wants
its own harness `pip install`s it, or lists its own directory in an overlay (an
overlay replaces the list) — and never touches this package.
`examples/mirobody_example_plugin/mirobody_example_plugin/agent.py` is the smallest possible one.

The contract is two methods, written out in full on
[`registry.AbstractAgent`](./registry.py):

```python
class MyAgent:
    def __init__(self, **kwargs): ...          # MODELS / PROMPTS / tool lists + the turn's values

    @classmethod
    def load_llm_clients(cls, models: dict) -> dict:      # optional; {name: client}
        return {}

    async def generate_response(self, user_id: str, messages: list[dict], **kwargs):
        yield {"type": "text", "text": "..."}                 # the blocks below
```

`**kwargs` is not optional: `language`, `session_id`, `file_list`, `provider`,
`prompt_name`, `timezone`, `record_owner` and `may_write` arrive that way, and
the chat layer may add one without breaking a plugin that predates it.
`user_id` is the person the turn is ABOUT — the care-circle target when someone
asks on another's behalf — and is already authorised; `record_owner` is that
person's name then, and `""` on the asker's own record; `may_write` says
whether the asker may change that record. `messages` carries ONLY this turn:
conversation state is the agent's own (the shipped one keys a LangGraph
checkpointer on `session_id`).

Every other agent runtime — Claude Code, Codex, Cursor, Claude Desktop, a Responses-API loop of
your own — is meant to reach the same data through `/mcp`, and needs nothing
from this directory.

## Seams

What an application building on mirobody binds, and what it does not:

| To | Bind | Not |
| --- | --- | --- |
| replace the agent | `mirobody.agents` entry point / `AGENT_DIRS`, against `registry.AbstractAgent` + [`wire/blocks.py`](./wire/blocks.py) (stdlib only, so a plugin needs no LangChain) | this module |
| add a tool | `mirobody.tools` entry point / `MCP_TOOL_DIRS` | — |
| render your own wire | [`wire/events_bridge.py`](./wire/events_bridge.py) → `mirobody.kernel.events`, the wire-neutral event vocabulary | `wire/stream.py`, which is this repository's own renderer |
| carry the turn over something other than SSE | `chat.turn.run`, which yields blocks; `chat.turn.stream` is the SSE framing over it and is five lines | — |
| build a deepagents agent | [`harness.py`](./harness.py), [`middleware/`](./middleware/), [`models/`](./models/), `filesystem/{naming,document_backend}.py` | — |

## Response blocks

An agent streams dicts named the way LangChain names them
([`wire/blocks.py`](./wire/blocks.py) is the vocabulary,
[`wire/stream.py`](./wire/stream.py) renders it for the shipped agent):

| Type | Fields | Meaning |
| --- | --- | --- |
| `text` | `text` | the answer, markdown, streamed |
| `reasoning` | `reasoning` | thinking or a progress note; foldable in the client |
| `tool_call` | `id`, `name`, `args` | one tool call, name and arguments together |
| `tool_result` | `tool_call_id`, `content`, `status`, `error_kind?`, `truncated?` | its result, content verbatim; the status keys come from the tool's envelope, not from the text |
| `interrupt` | `interrupt_id`, `name`, `args` | a paused run — `ask_user`; the next user message answers it |
| `usage` | `model`, `input_tokens`, `output_tokens`, `total_tokens`, `*_token_details?` | once, at the end; LangChain's `usage_metadata` shape, tokens only |
| `notice` | `message` | the SYSTEM talking to the user ("that model is not configured, using the default"), never the model's own words |
| `error` | `message` | user-visible; the agent stops |

Three more are about the stream rather than the model, and
[`chat/turn.py`](./chat/turn.py) emits them: `start` (`id`, the id the answer is
saved under), `heartbeat`, and `end` (`finish_reason`: `stop` / `error` /
`unavailable` / `empty`). The stored transcript keeps `end`'s reason, so a
reopened conversation can still say the turn was cut off.

Before 1.4.4 these were `reply` / `thinking` / `queryTitle` / `queryArguments` /
`queryDetail` / `costStatistics` / `widget` over one `content` field, invented
here. Transcripts written then are renamed when they are loaded
(`blocks.upgrade`), so old conversations still render.
