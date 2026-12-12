"""Durable questions and steering, delivered only at task action boundaries."""
from __future__ import annotations

import time
import uuid
from typing import Any
from . import runner


_PENDING_PRIVATE_TEXT: dict[tuple[str, str], str] = {}


def queue_input(task_id: str, text: str, *, question_id: str | None = None) -> dict[str, Any]:
    if not isinstance(text,str) or not text.strip() or len(text)>32768:
        raise ValueError('Send a nonempty answer or correction up to 32 KiB.')
    with runner._META_LOCK:
        task=runner.get_spudex_session(task_id)
        if not task or task.get('source') not in {'spudex_chat', 'hydra'} or task.get('parent_session_id') or task.get('closing'):
            raise ValueError('This Terminal task is unavailable.')
        question=task.get('pending_question') or {}
        if question_id and question.get('id')!=question_id:
            raise ValueError('This question is no longer waiting for an answer. Refresh the task.')
        pending=list(task.get('pending_inputs') or [])
        if len(pending)>=20:raise ValueError('This task already has several queued corrections. Wait for it to read them.')
        runner.remember_ssh_passwords(task_id, text=text, user_input=True)
        safe_text = runner.redact_for_session(task_id, text)
        item={'id':uuid.uuid4().hex,'text':safe_text,'kind':'answer' if question else 'steer','question_id':question.get('id'),'created_ts':time.time()}
        if safe_text != text:
            _PENDING_PRIVATE_TEXT[task_id, item["id"]] = text
        pending.append(item)
        runner.update_spudex_session(task_id,pending_inputs=pending,pending_question=None if question else task.get('pending_question'))
        runner.append_session_log(task_id,stream='user',text=text)
        return item


def consume_inputs(task_id: str) -> list[dict[str, Any]]:
    with runner._META_LOCK:
        task=runner.get_spudex_session(task_id)
        rows=list(task.get('pending_inputs') or [])
        if rows:
            history=[*(task.get('input_history') or []),*rows][-20:]
            runner.update_spudex_session(task_id,pending_inputs=[],input_history=history,last_user_message=rows[-1]['text'],completion_rejection=None)
        return [{**row, "text": _PENDING_PRIVATE_TEXT.pop((task_id, row["id"]), row["text"])} for row in rows]


def discard_private_input(task_id: str) -> None:
    with runner._META_LOCK:
        for key in list(_PENDING_PRIVATE_TEXT):
            if key[0] == task_id:
                _PENDING_PRIVATE_TEXT.pop(key)


def ask_user(task_id: str, question: str, choices: list[str] | None = None) -> dict[str, Any]:
    if not isinstance(question,str) or not question.strip():raise ValueError('Supply the specific question that blocks the task.')
    with runner._META_LOCK:
        runner.check_stop_requested(task_id)
        saved={'id':uuid.uuid4().hex,'question':question,'choices':list(choices or []),'created_ts':time.time()}
        runner.update_spudex_session(task_id,pending_question=saved,status='waiting_input',finished_ts=None,
            progress={'phase':'spudex_question','text':question,'status':'waiting_input'})
        runner.append_session_log(task_id,stream='assistant',text=question)
        return saved


def has_pending_input(task_id: str) -> bool:
    return bool(runner.get_spudex_session(task_id).get('pending_inputs'))
