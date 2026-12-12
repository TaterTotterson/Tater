import asyncio
import json
from typing import Any, Callable, Dict, List, Optional

from tater.identity.access import resolve_admin_status
from tater.extensions.results import action_failure, action_success

from .chat_loop import run_spudex_chat_turn
from .context import terminal_request_context
from .policy import resolve_spudex_cwd
from . import runner
from .runner import create_spudex_session, update_spudex_session
from .settings import (
    get_spudex_settings,
    spudex_enabled_for_platform,
    spudex_llm_overrides,
)
from .task_state import conversation_key, prepare_bound_task


SPUDEX_TOOL_ROWS = [
    {
        "id": "run_terminal_task",
        "description": (
            "send a natural-language request to run console or terminal work "
            "on the current PC where the assistant is running, including remote hosts via SSH; "
            "use for CPU/GPU/RAM/disk stats, OS/process diagnostics, scripts, file work, "
            "local servers, installs, or other command-line tasks. Its only required input "
            "is the task in natural language. The original request and conversation go "
            "directly to Terminal, which interprets connection details, applies normal "
            "defaults, asks any needed questions, and chooses and runs its commands. "
            "Follow-ups keep the Terminal context for the current conversation."
        ),
        "usage": '{"function":"run_terminal_task","arguments":{"request":"<full natural-language task>"}}',
    },
]

LITTLE_SPUD_PLATFORM = "little_spud"


def _platform_token(value: Any) -> str:
    return str(value or "").strip().lower().replace("-", "_")


def _little_spud_admin_access(
    *,
    platform: str,
    origin: Optional[Dict[str, Any]],
    redis_client: Any = None,
) -> Dict[str, Any]:
    if _platform_token(platform) != LITTLE_SPUD_PLATFORM:
        return {"allowed": True, "platform": _platform_token(platform)}

    status = resolve_admin_status(
        platform=LITTLE_SPUD_PLATFORM,
        origin=origin if isinstance(origin, dict) else {},
        redis_client=redis_client,
    )
    return {
        **status,
        "allowed": bool(status.get("matched")) and bool(status.get("is_admin")),
        "platform": LITTLE_SPUD_PLATFORM,
    }


def _little_spud_admin_failure(access: Dict[str, Any]) -> Dict[str, Any]:
    person_name = str(access.get("person_name") or "").strip()
    if bool(access.get("matched")) and person_name:
        message = (
            "Terminal access from Little Spud is restricted to People marked as admin. "
            f"{person_name} is not marked admin."
        )
    else:
        message = (
            "Terminal access from Little Spud requires this Little Spud identity "
            "to be linked to a Person marked as admin in Settings > People."
        )
    return action_failure(
        code="spudex_little_spud_admin_required",
        message=message,
        say_hint="Explain that Little Spud terminal access requires an admin-linked Person.",
    )


def spudex_hydra_tool_rows(
    *,
    platform: str,
    origin: Optional[Dict[str, Any]] = None,
    redis_client: Any = None,
) -> list[Dict[str, str]]:
    if not spudex_enabled_for_platform(platform, redis_client):
        return []
    access = _little_spud_admin_access(
        platform=platform,
        origin=origin,
        redis_client=redis_client,
    )
    if not bool(access.get("allowed")):
        return []
    return [dict(row) for row in SPUDEX_TOOL_ROWS]


def spudex_has_hydra_tool(
    tool_id: str,
    *,
    platform: str = "",
    origin: Optional[Dict[str, Any]] = None,
    redis_client: Any = None,
) -> bool:
    token = str(tool_id or "").strip()
    if token not in {str(row["id"]) for row in SPUDEX_TOOL_ROWS}:
        return False
    if platform:
        return bool(
            spudex_hydra_tool_rows(
                platform=platform,
                origin=origin,
                redis_client=redis_client,
            )
        )
    return bool(get_spudex_settings(redis_client).get("enabled"))


def spudex_tool_purpose_hint(tool_id: str) -> str:
    token = str(tool_id or "").strip()
    for row in SPUDEX_TOOL_ROWS:
        if row["id"] == token:
            return str(row.get("description") or "")
    return ""


def spudex_tool_usage_hint(tool_id: str) -> str:
    token = str(tool_id or "").strip()
    for row in SPUDEX_TOOL_ROWS:
        if row["id"] == token:
            return str(row.get("usage") or "")
    return ""


def _approval_required(
    settings: Dict[str, Any],
    argv: List[str],
    *,
    actor: str = "Hydra",
) -> Optional[Dict[str, Any]]:
    if bool(settings.get("full_access")):
        return None
    if not bool(settings.get("require_approval")):
        return None
    label = str(actor or "Hydra").strip() or "Hydra"
    return action_failure(
        code="spudex_approval_required",
        message=f"Terminal approval is enabled, so {label} did not run: {' '.join(argv)}",
        diagnosis={"argv": json.dumps(argv)},
        needs=[
            "Turn off Terminal approval in the Terminal tab, or run the command manually from the Terminal tab."
        ],
        say_hint="Explain that the Terminal command needs approval in the Tater UI.",
    )


async def _run_spudex_task(
    *,
    args: Dict[str, Any],
    platform: str,
    llm_client: Any,
    redis_client: Any,
    source: str = "hydra",
    approval_actor: str = "Hydra",
    session_id: str = "",
    progress_callback: Optional[Callable[..., Any]] = None,
    task_context: Optional[Dict[str, Any]] = None,
    conversation_binding: str = "",
) -> Dict[str, Any]:
    settings = get_spudex_settings(redis_client)
    supplied = task_context if isinstance(task_context, dict) else {}
    original = supplied.get("user_request")
    goal = str(
        (original if isinstance(original, str) and original.strip() else "")
        or args.get("request")
        or args.get("goal")
        or args.get("task")
        or args.get("nl")
        or args.get("prompt")
        or ""
    ).strip()
    if not goal:
        return action_failure(
            code="run_terminal_task_missing_request",
            message="run_terminal_task needs arguments.request with the natural-language terminal task.",
            needs=["Provide arguments.request as a natural-language terminal task."],
            say_hint="Ask what terminal task should be done.",
        )
    if llm_client is None or not hasattr(llm_client, "chat"):
        return action_failure(
            code="run_terminal_task_model_unavailable",
            message="run_terminal_task needs an available language model client.",
            say_hint="Explain that terminal task execution needs the assistant model to plan commands.",
        )

    # Generated request/command fields are deliberately not forwarded when the
    # original request is available. Terminal owns the whole NL task.
    original = original if isinstance(original, str) and original.strip() else goal
    handoff = terminal_request_context(original, supplied.get("conversation"))
    cwd = resolve_spudex_cwd(settings.get("default_cwd"))
    if session_id:
        clean_session_id = str(session_id)
        update_spudex_session(
            clean_session_id,
            status="running",
            goal=runner.get_spudex_session(clean_session_id).get("goal") or original,
            source=source,
            platform=platform,
            cwd=str(cwd),
            stop_requested=False,
        )
    else:
        try:
            session = prepare_bound_task(key=conversation_binding, goal=original, cwd=str(cwd), source=source, platform=platform)
        except RuntimeError as exc:
            return action_failure(code="spudex_task_busy", message=str(exc))
        if session.get("_controller_finishing"):
            active = runner._ACTIVE_TASKS.get(session["id"])
            if active is not None and active is not asyncio.current_task():
                await asyncio.shield(active)
                session = prepare_bound_task(key=conversation_binding, goal=original, cwd=str(cwd), source=source, platform=platform)
        clean_session_id = str(session["id"])
        if session.get("_active_controller") or session.get("pending_question"):
            from .interactions import queue_input
            try:
                queue_input(clean_session_id, original)
            except ValueError as exc:
                return action_failure(code="spudex_input_rejected", message=str(exc))
            if session.get("_active_controller"):
                return action_success(facts={"session_id": clean_session_id, "queued": True}, data={"session_id": clean_session_id, "queued": True}, summary_for_user="Your correction is queued for the running Terminal task. It will apply after the current action.")

    task = asyncio.current_task()
    if task is not None:
        runner.register_spudex_task(clean_session_id, task)
    try:
        return await run_spudex_chat_turn(
            session_id=clean_session_id,
            message=original,
            platform=platform,
            llm_client=llm_client,
            redis_client=redis_client,
            task_mode=True,
            task_context=handoff,
            progress_callback=progress_callback,
            approval_callback=lambda argv: _approval_required(settings, argv, actor=approval_actor),
        )
    except asyncio.CancelledError:
        runner.finish_spudex_plan(clean_session_id, success=False)
        update_spudex_session(clean_session_id, status="stopped", finished_ts=runner._now())
        raise
    finally:
        if runner._ACTIVE_TASKS.get(clean_session_id) is task:
            runner._ACTIVE_TASKS.pop(clean_session_id, None)


async def run_spudex_loop_task(
    *,
    args: Dict[str, Any],
    platform: str,
    llm_client: Any,
    redis_client: Any,
    source: str = "spudex_chat",
    approval_actor: str = "Terminal chat",
    session_id: str = "",
    progress_callback: Optional[Callable[..., Any]] = None,
) -> Dict[str, Any]:
    return await _run_spudex_task(
        args=args,
        platform=platform,
        llm_client=llm_client,
        redis_client=redis_client,
        source=source,
        approval_actor=approval_actor,
        session_id=session_id,
        progress_callback=progress_callback,
    )


async def run_spudex_hydra_tool(
    *,
    tool_id: str,
    args: Dict[str, Any],
    platform: str,
    origin: Optional[Dict[str, Any]] = None,
    llm_client: Any = None,
    redis_client: Any = None,
    progress_callback: Optional[Callable[..., Any]] = None,
    task_context: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    token = str(tool_id or "").strip()
    if token not in {str(row["id"]) for row in SPUDEX_TOOL_ROWS}:
        return None
    if not spudex_enabled_for_platform(platform, redis_client):
        return action_failure(
            code="spudex_disabled",
            message="Tater Terminal is disabled for this platform.",
            say_hint="Explain that Terminal must be enabled in the Terminal tab first.",
        )
    access = _little_spud_admin_access(
        platform=platform,
        origin=origin,
        redis_client=redis_client,
    )
    if not bool(access.get("allowed")):
        return _little_spud_admin_failure(access)

    payload = args if isinstance(args, dict) else {}
    if token != "run_terminal_task":
        return None

    overrides = spudex_llm_overrides(redis_client)
    binding = conversation_key(platform, origin)
    if overrides.get("host") or overrides.get("model"):
        from tater.llm.runtime import get_llm_client_from_env

        llm_kwargs: Dict[str, Any] = {
            "host": overrides.get("host"),
            "model": overrides.get("model"),
            "redis_conn": redis_client,
        }
        if overrides.get("provider") and overrides.get("model"):
            llm_kwargs["provider"] = overrides.get("provider")
        async with get_llm_client_from_env(**llm_kwargs) as spudex_llm_client:
            return await _run_spudex_task(
                args=payload,
                platform=platform,
                llm_client=spudex_llm_client,
                redis_client=redis_client,
                progress_callback=progress_callback,
                task_context=task_context,
                conversation_binding=binding,
            )
    return await _run_spudex_task(
        args=payload,
        platform=platform,
        llm_client=llm_client,
        redis_client=redis_client,
        progress_callback=progress_callback,
        task_context=task_context,
        conversation_binding=binding,
    )
