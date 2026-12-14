"""A side request to a local model waits while that model writes an answer.

On 2026-12-08 the large local size, its two slots shared between an answer
and the side requests sent to the same model (titles, page extraction),
answered at half speed and did not finish its benchmark questions.
"""

from __future__ import annotations

import asyncio
import contextvars
from types import SimpleNamespace

import pytest

from mirobody.kernel.infra.llm import answering as gate

LOCAL = SimpleNamespace(base_url="http://127.0.0.1:8080/v1", base_url_env="LOCAL_BASE_URL", model="qwen4-35b-a3b")
SAME = SimpleNamespace(base_url="http://127.0.0.1:8080/v1/", base_url_env="LOCAL_BASE_URL", model="qwen4-35b-a3b")
OCR = SimpleNamespace(base_url="http://127.0.0.1:8080/v1", base_url_env="LOCAL_BASE_URL", model="glm-ocr")
CLOUD = SimpleNamespace(base_url="https://api.example.invalid/v1", base_url_env="", model="qwen4-35b-a3b")


@pytest.fixture(autouse=True)
def fast_poll(monkeypatch):
    monkeypatch.setattr(gate, "_POLL_SEC", 0.01)
    yield
    assert not gate._live


async def test_a_side_request_waits_until_the_answer_is_written():
    order: list[str] = []

    async def side():
        await gate.wait_for_answers(SAME)
        order.append("side")

    with gate.answering(LOCAL):
        # Started outside the turn, as the title and an upload are.
        waiting = asyncio.get_running_loop().create_task(side(), context=contextvars.Context())
        await asyncio.sleep(0.05)
        order.append("answer done")
    await asyncio.wait_for(waiting, 1)
    assert order == ["answer done", "side"]


@pytest.mark.parametrize("spec", [OCR, CLOUD])
async def test_another_model_or_a_cloud_route_never_waits(spec):
    with gate.answering(LOCAL):
        await asyncio.wait_for(gate.wait_for_answers(spec), 0.5)


async def test_a_request_the_answer_makes_itself_never_waits():
    with gate.answering(LOCAL):
        # A task the turn starts copies its context, as LangGraph's tools do.
        await asyncio.wait_for(asyncio.create_task(gate.wait_for_answers(SAME)), 0.5)


async def test_a_wait_gives_up_and_goes_anyway():
    async def side():
        await gate.wait_for_answers(SAME, wait=0.05)

    with gate.answering(LOCAL):
        # A task started outside the turn, as the title and an upload are.
        waiting = asyncio.get_running_loop().create_task(side(), context=contextvars.Context())
        await asyncio.wait_for(waiting, 1)


async def test_a_turn_that_fails_leaves_no_answer_marked_live():
    with pytest.raises(RuntimeError), gate.answering(LOCAL):
        raise RuntimeError("synthetic")
    await asyncio.wait_for(gate.wait_for_answers(SAME), 0.5)


async def test_the_utility_paths_wait(monkeypatch):
    from mirobody.kernel.infra.llm import utils
    from mirobody.kernel.infra.llm.file_processors import dispatch

    held: list[str] = []

    async def wait(spec, **_):
        held.append(spec.model)
        raise asyncio.CancelledError  # stop before any request is made

    monkeypatch.setattr(utils, "wait_for_answers", wait)
    monkeypatch.setattr(dispatch, "wait_for_answers", wait)
    spec = SimpleNamespace(**vars(LOCAL), llm_type="openai", supports_image=True, key="")
    monkeypatch.setattr(utils, "_route", lambda *_: spec)
    monkeypatch.setattr(dispatch, "vision_route", lambda *_: spec)
    monkeypatch.setattr(dispatch, "served_vision", lambda *_, **__: None)

    async def loaded(_spec):
        return None

    monkeypatch.setattr(dispatch, "wait_until_loaded", loaded)
    for call in (utils.async_get_structured_output([{"role": "user", "content": "x"}], {"type": "json_object"}),
                 utils.async_get_text_completion([{"role": "user", "content": "x"}]),
                 dispatch.vision_extract(b"", "image/png", "x")):
        with pytest.raises(asyncio.CancelledError):
            await call
    assert held == ["qwen4-35b-a3b"] * 3
