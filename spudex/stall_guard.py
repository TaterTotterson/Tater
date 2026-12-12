"""Detect repeated failed work without limiting task steps or normal job waits."""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any


class StalledTask(RuntimeError):
    pass


_TERMINAL_ESCAPE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))")


@dataclass
class _InteractiveProgress:
    output: dict[str, None] = field(default_factory=dict)
    inputs: dict[str, int] = field(default_factory=dict)
    repeated_output: int = 0
    last_input: str = ""

    def observe(self, action: dict[str, Any], result: dict[str, Any]) -> str:
        sending_input = action.get("type") == "terminal_input"
        if sending_input:
            self.last_input = str(action.get("data") or "").strip()
        lines = [
            " ".join(line.replace("\x08", "").split())
            for entry in result.get("entries") or []
            for line in _TERMINAL_ESCAPE.sub("", str(entry.get("text") or "")).splitlines()
        ]
        echoes = tuple(" ".join(line.split()) for line in self.last_input.splitlines() if line.strip())
        evidence = {hashlib.sha256(line.encode()).hexdigest() for line in lines if line and not line.endswith(echoes)}
        if evidence.difference(self.output):
            self.inputs.clear()
            self.repeated_output = 0
            self.output.update(dict.fromkeys(evidence))
            while len(self.output) > 128:
                self.output.pop(next(iter(self.output)))
            return ""
        if not sending_input:
            return ""
        submitted = hashlib.sha256(self.last_input.encode()).hexdigest()
        repeats = self.inputs.get(submitted, 0) + 1
        self.inputs[submitted] = repeats
        if len(self.inputs) > 128:
            self.inputs.pop(next(iter(self.inputs)))
        if evidence:
            self.repeated_output += 1
        repeats = max(repeats, self.repeated_output)
        if repeats >= 6:
            raise StalledTask("The interactive shell kept receiving input without new evidence of progress. The requested result is unverified.")
        if repeats == 3:
            return "Repeated shell input produced no new evidence. Check the actual result or ask what is needed before sending more input."
        return ""


class StallGuard:
    def __init__(self):
        self.failures: dict[str,int]={}
        self.steering_generation=0
        self.last_observation = None
        self.unchanged = 0
        self.interactive: dict[str, _InteractiveProgress] = {}

    def reset(self):
        self.failures.clear();self.steering_generation+=1
        self.last_observation = None
        self.unchanged = 0
        self.interactive.clear()

    async def observe(self, action: dict[str,Any], result: dict[str,Any]) -> str:
        if result.get("ok") and action.get("type") in {"terminal_input", "job_poll"}:
            job = str(result.get("job_id") or action.get("job_id") or "")
            if job and result.get("status") in {"queued", "running"}:
                return self.interactive.setdefault(job, _InteractiveProgress()).observe(action, result)
            self.interactive.pop(job, None)
            return ""
        target={key:value for key,value in action.items() if key not in {'reason','plan','memory_summary'}}
        if result.get('ok') and action.get('type') not in {'job_poll','list_jobs','reply','ask_user','terminal_input'}:
            observation={key:result.get(key) for key in ('status','returncode','stdout','stderr','result','content') if key in result}
            signature=hashlib.sha256(json.dumps([target,observation],sort_keys=True,default=str).encode()).hexdigest()
            self.unchanged = self.unchanged + 1 if signature == self.last_observation else 1
            self.last_observation = signature
            if self.unchanged >= 6:
                raise StalledTask('The same action returned the same result repeatedly without progress. The task is saved; use a different approach or provide new information.')
            if self.unchanged == 3:
                return 'This action has already returned the same result repeatedly. Use the observed result, verify and finish, or change approach instead of repeating unchanged work.'
        if result.get('ok'):
            if action.get('type') not in {'job_poll','list_jobs','reply','ask_user','read_file','list_files','search_files','read_context'}:
                self.failures.clear()
            return ''
        # Reasons, plans and reply phrasing are not progress; compare the work
        # attempted and the observed failure rather than the narration.
        target={key:value for key,value in action.items() if key not in {'reason','plan','memory_summary'}}
        error=result.get('error') or {}
        signature=hashlib.sha256(json.dumps([target,error,result.get('returncode'),str(result.get('stderr') or '')[-2000:]],sort_keys=True,default=str).encode()).hexdigest()
        repeats=self.failures.get(signature,0)+1;self.failures[signature]=repeats
        if len(self.failures) > 128:
            self.failures.pop(next(iter(self.failures)))
        if repeats>=3:
            raise StalledTask('The same action failed repeatedly without a successful change. The task is saved; it needs a different approach or missing information.')
        if repeats==2:
            await asyncio.sleep(.5)
            return 'This identical action has already failed. Use a different approach, resolve its cause, or ask for the specific missing information before repeating it.'
        return ''
