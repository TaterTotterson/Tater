"""Task-owned command jobs and interactive terminal tools."""
from __future__ import annotations

import asyncio
from typing import Any

from . import runner, terminal


def owned_job(task_id: str, job_id: str) -> dict[str, Any]:
    job = runner.get_spudex_session(job_id)
    if not job or job.get("parent_session_id") != task_id:
        raise ValueError("This job does not belong to the current task.")
    return job


def list_jobs(task_id: str) -> list[dict[str, Any]]:
    rows = []
    for row in runner.child_sessions(task_id):
        if row.get("status") in {"running", "queued"} and row["id"] not in runner._ACTIVE_PROCESSES and row["id"] not in runner._ACTIVE_TASKS:
            row = runner.update_spudex_session(row["id"], status="interrupted", finished_ts=runner._now())
        rows.append({key: row.get(key) for key in ("id", "job_kind", "status", "interactive", "pid", "cwd", "command", "returncode", "finished_ts")})
    active = [row for row in rows if row.get("status") in {"queued", "running"}]
    finished = [row for row in rows if row.get("status") not in {"queued", "running"}]
    return active + finished[:20]


async def poll_job(task_id: str, job_id: str, *, after_seq: int | None = None, wait_ms: int = 250) -> dict[str, Any]:
    job = owned_job(task_id, job_id)
    runner.check_stop_requested(task_id)
    saved = runner.get_spudex_session(task_id)
    cursors = dict(saved.get("job_cursors") or {})
    cursor = max(0, int(after_seq if after_seq is not None else cursors.get(job_id, 0)))
    deadline = asyncio.get_running_loop().time() + max(0, min(10000, int(wait_ms))) / 1000
    while True:
        runner.check_stop_requested(task_id)
        output = runner.read_spudex_logs(job_id, after_seq=cursor, limit=100)
        job = owned_job(task_id, job_id)
        if output["entries"] or job.get("status") not in {"queued", "running"} or asyncio.get_running_loop().time() >= deadline:
            break
        await asyncio.sleep(.025)
    cursors[job_id] = max(int(cursors.get(job_id, 0)), int(output.get("last_seq") or cursor))
    runner.update_spudex_session(task_id, job_cursors=cursors)
    return {"ok": True, "job_id": job_id, "status": job.get("status"), "returncode": job.get("returncode"), "entries": output["entries"], "last_seq": output["last_seq"], "has_more": output.get("has_more", False)}


async def execute_job_action(task_id: str, decision: dict[str, Any], *, redis_client: Any) -> dict[str, Any]:
    kind = decision["type"]
    runner.check_stop_requested(task_id)
    if kind == "list_jobs":
        return {"ok": True, "jobs": list_jobs(task_id)}
    if kind == "terminal_start":
        result = await terminal.start_terminal(parent_session_id=task_id, cwd=str(decision.get("cwd") or ""), redis_client=redis_client)
        job_id = result["session"]["id"]
        runner.append_session_log(task_id, stream="system", text=f"Opened interactive job {job_id}.")
        return await poll_job(task_id, job_id, wait_ms=250)
    job_id = str(decision.get("job_id") or "")
    owned_job(task_id, job_id)
    if kind == "job_stop":
        await runner.stop_spudex_session(job_id)
        return {"ok": True, "job_id": job_id, "status": "stopped"}
    if kind == "terminal_input":
        job = owned_job(task_id, job_id)
        if not job.get("interactive"):
            raise ValueError("Keyboard input is only available for an interactive terminal job.")
        data = decision.get("data")
        if not isinstance(data, str):
            raise ValueError("Terminal input must be a string, including a newline to submit a command.")
        runner.mark_task_change(task_id)
        await terminal.write_terminal(job_id, data, redis_client=redis_client)
        result = await poll_job(task_id, job_id, after_seq=decision.get("after_seq"), wait_ms=decision.get("wait_ms", 250))
        return {**result, "input_delivered": True}
    return await poll_job(task_id, job_id, after_seq=decision.get("after_seq"), wait_ms=decision.get("wait_ms", 250))
