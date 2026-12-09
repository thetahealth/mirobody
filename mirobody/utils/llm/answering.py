"""A side request to a local model waits while that model writes an answer.

llama.cpp's router serves each model with two slots sharing one batch
(docker/local-models.ini: `np = 2`, `kv-unified`), and the `local-utils`
entry is the agent's own model with thinking off. So a conversation title,
a document's page extraction, a file summary or a report-date probe sent
while a person waits on an answer takes half of that model, and the answer
slows to match: on 2026-12-08 the large size read prompts at about 75
tokens/s alone (a benchmark prompt is about 11,000), and half that beside a
side request, so it did not finish its questions in time.

The turn registers the model it answers with (`answering`), and a side
request to that same local model (same address, same model id) waits until
no answer is being written (`wait_for_answers`), up to `ANSWER_WAIT_SEC`,
then goes anyway: waiting must not starve an upload while one conversation
follows another. A request made inside the turn (an image `read_file` sends
to the same model) is part of the answer and never waits. A cloud route is
never held: its provider runs the two requests apart.

Per process: the profile's scenario, written by the worker, is not held.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

logger = logging.getLogger(__name__)

#: The longest a side request waits for the answers before it goes anyway.
ANSWER_WAIT_SEC = 600.0
_POLL_SEC = 1.0

_live: dict[tuple[str, str], int] = {}
_in_answer: ContextVar[tuple[str, str] | None] = ContextVar("in_answer", default=None)


def _key(spec: Any) -> tuple[str, str] | None:
    """The model a route reaches, for a local route only: one whose address
    is configuration (`base_url_env`), as `served` decides it everywhere."""
    if spec is None or not (getattr(spec, "base_url_env", "") and getattr(spec, "base_url", "")):
        return None
    return (spec.base_url.rstrip("/"), getattr(spec, "model", ""))


@contextmanager
def answering(spec: Any) -> Iterator[None]:
    """While the block runs, an answer is being written by `spec`'s model."""
    key = _key(spec)
    if key is None:
        yield
        return
    _live[key] = _live.get(key, 0) + 1
    token = _in_answer.set(key)
    try:
        yield
    finally:
        _live[key] -= 1
        if not _live[key]:
            del _live[key]
        try:
            _in_answer.reset(token)
        except ValueError:
            # A turn's generator closed from another task (its finalizer) is
            # in another context; that context is discarded anyway.
            pass


async def wait_for_answers(spec: Any, *, wait: float | None = None) -> None:
    """Return once no answer is being written by `spec`'s local model, or
    after `wait` seconds (`ANSWER_WAIT_SEC`). At once for a cloud route and
    for a request the answer itself makes."""
    key = _key(spec)
    if key is None or _in_answer.get() == key or not _live.get(key):
        return
    start = time.monotonic()
    deadline = start + (ANSWER_WAIT_SEC if wait is None else wait)
    while _live.get(key) and time.monotonic() < deadline:
        await asyncio.sleep(_POLL_SEC)
    model, duration_ms, answer_count = key[1], int((time.monotonic() - start) * 1000), _live.get(key, 0)
    # `answer_count` above 0: it gave up and went beside them.
    logger.info("side request waited for an answer: model=%s duration_ms=%d answer_count=%d",
                model, duration_ms, answer_count)


__all__ = ["ANSWER_WAIT_SEC", "answering", "wait_for_answers"]
