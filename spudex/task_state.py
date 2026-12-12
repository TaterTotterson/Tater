"""Persistent task bindings derived only from trusted conversation identities."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from . import runner


def conversation_key(platform: str, origin: dict[str, Any] | None) -> str:
    source = origin if isinstance(origin, dict) else {}
    owner = str(source.get('person_id') or source.get('user_id') or source.get('node_id') or '')
    scope = str(source.get('scope') or source.get('session_id') or source.get('conversation_id') or source.get('chat_id') or source.get('channel_id') or '')
    if not owner or not scope:
        return ''
    device = str(source.get('node_id') or source.get('device_id') or '')
    return hashlib.sha256(json.dumps([platform, owner, scope, device], ensure_ascii=False).encode()).hexdigest()


def prepare_bound_task(*, key: str, goal: str, cwd: str, platform: str, source: str) -> dict[str, Any]:
    path = runner.SPUDEX_DIR / 'conversation-tasks.json'
    with runner._META_LOCK:
        try:
            bindings = json.loads(path.read_text())
        except (OSError, ValueError):
            bindings = {}
        if not isinstance(bindings, dict):
            bindings = {}
        session = runner.get_spudex_session(str(bindings.get(key) or '')) if key else {}
        if session and (session.get('conversation_key') != key or session.get('closing')):
            session = {}
        if session:
            active = runner._ACTIVE_TASKS.get(session['id'])
            if (active and not active.done()) or session['id'] in runner._ACTIVE_PROCESSES:
                return {**session, '_active_controller': True, '_controller_finishing': session.get('status') not in {'queued', 'running'}}
            return runner.update_spudex_session(session['id'], stop_requested=False, status='queued', finished_ts=None,
                last_user_message=goal, progress={'phase':'queued','text':'Continuing this conversation’s Terminal task'})
        session = runner.create_spudex_session(label=f'Terminal task: {goal[:80]}', goal=goal, cwd=cwd, source=source, platform=platform)
        session = runner.update_spudex_session(session['id'], conversation_key=key)
        if key:
            bindings[key] = session['id']
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix('.tmp')
            temporary.write_text(json.dumps(bindings, sort_keys=True))
            temporary.replace(path)
        return session
