"""
Chat Summary Generation Module

Provides conversation summary generation using the unified LLM interface.
Automatically selects the best available LLM provider.
"""

import json
import logging
from typing import Any
from mirobody.agent.wire.blocks import answer_text, upgrade
from mirobody.kernel.citations import strip as strip_citations
from mirobody.kernel.ops import is_driver_exception
from mirobody.kernel.infra import execute_query
from mirobody.kernel.infra.llm import async_get_text_completion
from mirobody.kernel.llm_output import strip_code_fence, strip_wrapping

logger = logging.getLogger(__name__)


#-----------------------------------------------------------------------------

def _reply_text(content):
    """Flatten a stored transcript down to just what was said.

    A message row holds either plain text or the JSON transcript a turn
    persisted (text / reasoning / tool blocks). For a title we want only the
    answer. Anything that is not that shape is returned untouched: this runs
    over very old rows too, which is what `upgrade` is for.
    """
    if not isinstance(content, str):
        return content
    try:
        parsed = json.loads(content)
    except Exception:
        return content
    if not isinstance(parsed, list):
        return content
    return strip_citations(answer_text(upgrade(parsed)))  # a title carries no citation markup
async def generate_summary(conversation_text: str, provider: str | None = None) -> str:
    """Generate a topic title from the user's question only."""
    try:
        if len(conversation_text.strip()) < 5:
            return conversation_text.strip()

        prompt = f"""Write a short topic title for the user's question in this conversation.

                Rules:
                - Title the USER'S QUESTION ONLY. Do NOT include the assistant's
                  answer, diagnosis, conclusion, numbers, or interpretation.
                - If multiple user turns appear, anchor on the first non-trivial one.
                - Max 50 characters.
                - Same language as the user's question.
                - Output only the title text — no quotes, no explanations, no prefixes.

                Conversation:
                {conversation_text[:1000]}

                Title:"""
        result = await async_get_text_completion(
            messages=[{"role": "user", "content": prompt}],
            provider=provider,
            temperature=0,
            max_tokens=100,
        )

        # The prompt says "no quotes, no prefixes"; models add both anyway.
        # Peeled here, by the one implementation, rather than banned there.
        summary = strip_wrapping(strip_code_fence(result))

        if len(summary) > 60:
            summary = summary[:57] + "..."

        logger.info("Generated summary (chars=%d)", len(summary))
        return summary
            
    except Exception as e:
        logger.warning("summary generation failed: error_type=%s", type(e).__name__)
        # The first line, without the "User: " label the transcript above put
        # on it: the label used to be stripped only from a line long enough to
        # be cut, so a short question's title read "User: my LDL?".
        first_line = conversation_text.split("\n")[0].removeprefix("User:").removeprefix("Assistant:").strip()
        return first_line[:50] + "..." if len(first_line) > 50 else first_line

#-----------------------------------------------------------------------------

async def generate_and_save_summary(user_id: str, session_id: str, provider: str | None = None) -> dict[str, Any]:
    try:
        messages_sql = """
            SELECT role, decrypt_content(content) AS content, created_at
            FROM th_messages
            WHERE session_id = :session_id AND user_id = :user_id
            ORDER BY created_at ASC
            LIMIT 10
        """
        
        messages = await execute_query(
            messages_sql,
            params={"session_id": session_id, "user_id": user_id}
        )
        
        if not messages:
            logger.warning("no messages for summary: session=%s", session_id)
            return None

        # We only feed user turns into the summarizer so the LLM can't
        # accidentally lift the assistant's answer/diagnosis into the
        # title. In compare mode every pane sees the same user question,
        # so this keeps sibling sessions' summaries aligned.
        conversation_text = ""
        for msg in messages[:10]:
            role = msg.get("role", "")
            if role != "user":
                continue
            content = msg.get("content", "")

            content = _reply_text(content)

            conversation_text += f"User: {content}\n\n"

        # Fallback: if for some reason there were no user-role rows (very old
        # legacy sessions sometimes mis-tag), fall back to the original mixed
        # behaviour so we still produce some title rather than empty string.
        if not conversation_text.strip():
            for msg in messages[:10]:
                role = msg.get("role", "")
                content = msg.get("content", "")
                content = _reply_text(content)
                role_label = "User" if role == "user" else "Assistant"
                conversation_text += f"{role_label}: {content}\n\n"
        
        summary = await generate_summary(conversation_text.strip(), provider=provider)

        if not await save_conversation_summary(user_id, session_id, summary):
            return None
        logger.info("conversation summary saved: session=%s chars=%d", session_id, len(summary))
        return {"event": "summary_generated", "session_id": session_id, "summary": summary}

    except Exception as e:
        logger.error("conversation summary failed: error_type=%s", type(e).__name__,
                     exc_info=not is_driver_exception(e))
        return None

#-----------------------------------------------------------------------------

async def save_conversation_summary(user_id: str, session_id: str, summary: str) -> bool:
    """Title a session that has no title yet; True if this call wrote it.

    The only writer of `th_sessions.summary`. A title, once set, stays: the
    sidebar keeps the name a person last saw, and a title someone gives a
    session is not replaced by a generated one. `/api/session` creates the row
    with an empty title, so this fills it rather than inserting one: an upload
    used to insert its own row with no `query_user_id` and a ten-character
    "file: ..." title that kept the generated one from ever being written.
    The condition is in the statement, so two turns titling at once leave the
    first title, not whichever wrote last.
    """
    try:
        rows = await execute_query(
            """
            UPDATE th_sessions SET summary = :summary, in_use = TRUE
            WHERE session_id = :session_id AND user_id = :user_id
              AND (summary IS NULL OR summary IN ('', 'New Session'))
            RETURNING session_id
            """,
            params={"user_id": user_id, "session_id": session_id, "summary": summary},
        )
        written = bool(rows)
        logger.info("conversation summary: session=%s chars=%d written=%s", session_id, len(summary), written)
        return written

    except Exception as e:
        logger.error("saving conversation summary failed: error_type=%s", type(e).__name__,
                     exc_info=not is_driver_exception(e))
        return False

#-----------------------------------------------------------------------------
