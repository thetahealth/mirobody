"""A router's failure is the envelope with HTTP 200, or a named exception.

`server/envelope.py` says it: `code` is HTTP-like, the status itself stays
200, and the web client was written against that (its HTTP layer rejects a
non-2xx answer before the handler that reads `code` and `msg` sees it). Three
answers in `user_router` wrapped the envelope in a 404 or a 500, so the web
client never read their message.

Also here: the two mail validators verify a code through one method.
"""

from __future__ import annotations

import ast
import pathlib

import pytest

pytest.importorskip("fastapi", reason="the routers need the [app] extra")

import mirobody
from mirobody.user.auth import email

_ROUTERS = pathlib.Path(mirobody.__file__).resolve().parent / "server" / "routers"

#: Named in `server/envelope.py` as answering in another shape on purpose.
_OTHER_SHAPES = {"apple_router.py", "records_router.py"}


def _status_wrapped_answers(path: pathlib.Path) -> list[int]:
    """Lines that build a `JSONResponse` with an explicit `status_code`."""
    found = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if not isinstance(node, ast.Call):
            continue
        name = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
        if name == "JSONResponse" and any(keyword.arg == "status_code" for keyword in node.keywords):
            found.append(node.lineno)
    return found


def test_the_named_exceptions_are_real_files():
    assert _OTHER_SHAPES <= {path.name for path in _ROUTERS.glob("*.py")}


@pytest.mark.parametrize("path", sorted(p for p in _ROUTERS.glob("*.py") if p.name not in _OTHER_SHAPES),
                         ids=lambda p: p.name)
def test_no_router_wraps_an_answer_in_another_status(path):
    assert not _status_wrapped_answers(path), (
        f"{path.name} answers with a status of its own at lines {_status_wrapped_answers(path)}; "
        "return err(...) or failed(...) and leave the status at 200"
    )


def test_both_mail_validators_verify_through_the_one_method():
    shared = email._CodeVerificationMixin.verify
    assert email.MandrillEmailValidator.verify is shared
    assert email.SMTPEmailValidator.verify is shared
