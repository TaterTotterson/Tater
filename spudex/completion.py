"""Completion checks based on recorded execution, rather than reply wording."""
from __future__ import annotations

from . import runner


def completion_blocker(task_id: str) -> str:
    task = runner.get_spudex_session(task_id)
    check = task.get('verification') or {}
    revision = int(task.get('work_revision') or 0)
    if check.get('status') == 'failed':
        return 'The latest verification failed. Fix the result and verify again, or report the task as failed/blocked.'
    destinations = task.get("verification_destinations") or []
    if destinations:
        return f"Use a read-only verify action on {', '.join(destinations)} to confirm the requested result there."
    if task.get('needs_verification') or (revision and (check.get('status') != 'passed' or int(check.get('revision', -1)) != revision)):
        return 'The latest work has not been verified. Run a verify action that checks the requested outcome before reporting completion.'
    verified_at = float(check.get('ts') or 0)
    for child in runner.child_sessions(task_id):
        if child.get('status') in {'failed', 'interrupted'} and float(child.get('finished_ts') or 0) > verified_at:
            return f"Owned job {child['id']} failed or was interrupted after the last verification. Inspect it and verify the requested outcome again."
    return ''
