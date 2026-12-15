"""A chat session's title has one writer, the chat module.

An upload through chat wrote its own title: on the web client's sessions the
row already existed and the write did nothing; on a session it reached first
it inserted a row with no `query_user_id` and a ten-character "file: ..."
title that kept the generated title from ever being written. The database
cases are in `test_postgres_regressions.py`; this one keeps a second writer
from coming back.
"""

import re
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1]
WRITES = re.compile(r"\b(INSERT\s+INTO|UPDATE)\s+th_sessions\b", re.IGNORECASE)


def test_only_the_chat_module_writes_th_sessions():
    writers = sorted(
        path.relative_to(PACKAGE).as_posix()
        for path in PACKAGE.rglob("*.py")
        if "tests" not in path.parts and WRITES.search(path.read_text(encoding="utf-8"))
    )
    assert writers == ["agent/chat/session.py", "agent/chat/summary.py"]
