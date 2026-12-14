"""The kernel's shared code that reaches past numpy, imported one module at a time.

A helper more than one stage uses lives in `mirobody.kernel`. The rest of the
kernel is stdlib + numpy; what is here cannot be: the config loader and the
database (psycopg, SQLAlchemy), the model clients (anthropic, openai), the
HTTP helpers (starlette), `net` (aiohttp), `prompts` (jinja2), `render` (PIL),
the encrypted stores (cryptography), and `config.served`, which asks a local
model server over HTTP. It imports no stage, and only the stages import it:
import-linter's contracts in `pyproject.toml` say so, which is what keeps
these packages out of a base install.

This package is consumed by two very different installs: the ``[app]`` server,
which uses everything here, and the ``[agent]`` library extra, or a consumer
that wants only ``infra.sse``, ``infra.net`` or ``infra.prompts``. A package
``__init__`` that eagerly imported the config loader, the HTTP helpers and the
database module would make ``import mirobody.kernel.infra.sse`` require
``ruamel.yaml``, ``starlette`` and a database driver. So the names this
package re-exports are resolved lazily (PEP 562): ``from mirobody.kernel.infra
import execute_query`` works, and importing one leaf module costs only that
module.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

#: re-exported name -> the module that defines it.
_EXPORTS = {
    "Config": ".config",
    "global_config": ".config",
    "safe_read_cfg": ".config",
    "JsonFormatter": ".log",
    "init_log_console": ".log",
    "init_log_file": ".log",
    "init_log": ".log",
    "request_origin": ".http",
    "get_client_ip": ".http",
    "get_jwt_token": ".http",
    "json_response": ".http",
    "json_response_with_code": ".http",
    "jsonrpc_result": ".http",
    "jsonrpc_error": ".http",
    "redirect": ".http",
    "Request": "starlette.requests",
    "Response": "starlette.responses",
    "StreamingResponse": "starlette.responses",
    "Route": "starlette.routing",
    "execute_query": ".db",
}


def __getattr__(name: str):
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(module, __name__), name)
    globals()[name] = value  # resolve once
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))


if TYPE_CHECKING:  # the same names, visible to type checkers and IDEs
    from starlette.requests import Request
    from starlette.responses import Response, StreamingResponse
    from starlette.routing import Route

    from .config import Config, global_config, safe_read_cfg
    from .db import execute_query
    from .http import (
        get_client_ip,
        get_jwt_token,
        json_response,
        json_response_with_code,
        jsonrpc_error,
        jsonrpc_result,
        redirect,
        request_origin,
    )
    from .log import JsonFormatter, init_log, init_log_console, init_log_file
