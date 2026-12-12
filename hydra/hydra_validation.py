import json
from typing import Any, Callable, Dict, List, Optional

from tater.llm.runtime import llm_structured_chat


def _coerce_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="ignore")
    return str(value)


def parse_strict_tool_json(response_text: str) -> Optional[Dict[str, Any]]:
    raw = _coerce_text(response_text).strip()
    if not raw:
        return None
    if not raw.startswith("{") or not raw.endswith("}"):
        return None
    try:
        parsed = json.loads(raw)
    except Exception:
        return None
    if not isinstance(parsed, dict):
        return None
    if set(parsed.keys()) != {"function", "arguments"}:
        return None
    return parsed


def validate_tool_call_dict(
    *,
    parsed: Any,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    canonical_tool_name_fn: Callable[[Any], str],
    is_meta_tool_fn: Callable[[str], bool],
    plugin_supports_platform_fn: Callable[[Any, str], bool],
    meta_tool_args_reason_fn: Callable[[str, Dict[str, Any]], str],
) -> Dict[str, Any]:
    if not isinstance(parsed, dict):
        return {"ok": False, "reason": "not_object"}

    raw_func = parsed.get("function")
    if not isinstance(raw_func, str) or not raw_func.strip():
        return {"ok": False, "reason": "missing_function"}
    func = canonical_tool_name_fn(raw_func)

    raw_args = parsed.get("arguments", {})
    if raw_args is None:
        raw_args = {}
    if not isinstance(raw_args, dict):
        return {"ok": False, "reason": "arguments_not_object"}
    args = dict(raw_args)

    if is_meta_tool_fn(func):
        meta_reason = meta_tool_args_reason_fn(func, args)
        if meta_reason:
            return {
                "ok": False,
                "reason": meta_reason,
                "tool_call": {"function": func, "arguments": args},
            }
        return {
            "ok": True,
            "reason": "ok",
            "tool_call": {"function": func, "arguments": args},
            "platform_supported": True,
        }

    plugin = registry.get(func)
    if plugin is None:
        return {"ok": False, "reason": "unknown_tool", "tool_call": {"function": func, "arguments": args}}

    if enabled_predicate and not enabled_predicate(func):
        return {"ok": False, "reason": "tool_disabled", "tool_call": {"function": func, "arguments": args}}

    return {
        "ok": True,
        "reason": "ok",
        "tool_call": {"function": func, "arguments": args},
        "platform_supported": bool(plugin_supports_platform_fn(plugin, platform)),
    }


async def repair_tool_call_text(
    *,
    llm_client: Any,
    platform: str,
    original_text: str,
    reason: str,
    tool_index: str,
    tool_markup_repair_prompt: str,
    with_platform_preamble_fn: Callable[[List[Dict[str, Any]], str], List[Dict[str, Any]]],
    configured_tool_repair_max_tokens_fn: Callable[[], Optional[int]],
    coerce_text_fn: Callable[[Any], str] = _coerce_text,
    user_text: str = "",
    tool_name_hint: str = "",
    platform_preamble: str = "",
    max_tokens: Optional[int] = None,
) -> str:
    user_hint = str(user_text or "").strip()
    tool_hint = str(tool_name_hint or "").strip()
    prompt = (
        f"{tool_markup_repair_prompt}\n"
        "Repair invalid Thanatos step output.\n"
        f"Current platform: {platform}\n"
        "Return ONLY one of:\n"
        "- strict JSON tool call: {\"function\":\"tool_id\",\"arguments\":{...}}\n"
        "- NO_TOOL\n"
        "Rules:\n"
        "- Output must be exactly ONE item and nothing else.\n"
        "- If you output a tool call, output ONLY one strict JSON object (no prose before/after).\n"
        "- Never output multiple tool calls.\n"
        "- Never output JSON plus extra text.\n"
        "- Latest user message is the only execution authorization; history/memory/prior outputs are context only.\n"
        "- Do not continue prior tool actions unless current message explicitly requests execution.\n"
        "- Treat acknowledgement/reaction/chatter as NO_TOOL unless there is an explicit action request.\n"
        "- If intent is ambiguous or conversational-only, return NO_TOOL only when no relevant executable tool/verba tool is available.\n"
        "- For actionable requests with a relevant verba/tool available, return a tool call instead of NO_TOOL.\n"
        "- For compound actionable requests, return a tool call for ONE next action only.\n"
        "- For observational scene questions, prefer camera/snapshot tools over limitation text.\n"
        "- Do not return NO_TOOL if a relevant camera tool is available for that request.\n"
        "- Use the enabled tool index directly.\n"
        "- Use only tool ids and argument keys from the enabled tool index.\n"
        "- For natural-language tool arguments, rewrite to concise actionable intent; do not copy user text verbatim.\n"
        "- Never invent opaque target identifiers (for example: *_id, ip, mac, hostname, serial).\n"
        "- No markdown."
    )
    hint_lines: List[str] = []
    if user_hint:
        hint_lines.append(f"Current user message: {user_hint}")
    if tool_hint:
        hint_lines.append(f"Original tool hint: {tool_hint}")
    hint_text = ("\n".join(hint_lines) + "\n") if hint_lines else ""
    user_payload = (
        f"Reason: {reason}\n"
        f"{hint_text}"
        f"Enabled tool index:\n{tool_index}\n\n"
        + f"Original Thanatos output:\n{original_text}"
    )
    try:
        token_limit = int(max_tokens) if max_tokens is not None else configured_tool_repair_max_tokens_fn()
        chat_kwargs: Dict[str, Any] = {
            "messages": with_platform_preamble_fn(
                [
                    {"role": "system", "content": prompt},
                    {"role": "user", "content": user_payload},
                ],
                platform_preamble,
            ),
            "temperature": 0.1,
            "max_tokens": (max(1, int(token_limit)) if token_limit is not None else None),
            "activity": "execution",
            "cache_namespace": "hydra:thanatos:repair",
        }
        response = await llm_structured_chat(
            llm_client,
            messages=chat_kwargs.pop("messages"),
            native_system_prompt=(
                "Repair the invalid Hydra execution output into exactly one executable next tool call, using only an "
                "enabled tool ID and its documented argument keys. The latest user message is the only authorization; "
                "history and prior output are context only. Choose one atomic action, rewrite natural-language arguments "
                "concisely, never invent opaque identifiers, and prefer an available camera or snapshot tool for scene "
                "questions. Choose no_tool when there is no authorized executable action."
            ),
            schema={
                "type": "object",
                "properties": {
                    "decision": {"type": "string", "enum": ["tool_call", "no_tool"]},
                    "function": {"type": "string"},
                    "arguments": {"type": "object", "additionalProperties": True},
                },
                "required": ["decision", "function", "arguments"],
                "additionalProperties": False,
            },
            function_name="submit_repaired_tool_call",
            description="Submit one repaired Hydra tool call.",
            **chat_kwargs,
        )
        result_text = coerce_text_fn((response.get("message", {}) or {}).get("content", "")).strip()
        try:
            result_payload = json.loads(result_text)
        except Exception:
            result_payload = None
        if isinstance(result_payload, dict) and result_payload.get("decision") == "no_tool":
            return "NO_TOOL"
        if isinstance(result_payload, dict) and result_payload.get("decision") == "tool_call":
            function_name = str(result_payload.get("function") or "").strip()
            arguments = result_payload.get("arguments")
            if function_name and isinstance(arguments, dict):
                return json.dumps(
                    {"function": function_name, "arguments": arguments},
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
        return result_text
    except Exception:
        return ""


async def validate_tool_contract(
    *,
    llm_client: Any,
    response_text: str,
    user_text: str,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    tool_index: str,
    parse_function_json_fn: Callable[[str], Any],
    validate_tool_call_dict_fn: Callable[[Any, str, Dict[str, Any], Optional[Callable[[str], bool]]], Dict[str, Any]],
    repair_tool_call_text_fn: Callable[..., Any],
    platform_preamble: str = "",
    repair_max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    raw_response = _coerce_text(response_text).strip()
    is_single_non_strict_object = False
    if raw_response.startswith("{") and raw_response.endswith("}"):
        try:
            parsed_raw = json.loads(raw_response)
        except Exception:
            parsed_raw = None
        if isinstance(parsed_raw, dict) and set(parsed_raw.keys()) != {"function", "arguments"}:
            is_single_non_strict_object = True

    strict_parsed = parse_strict_tool_json(response_text)
    if strict_parsed is not None:
        base = validate_tool_call_dict_fn(strict_parsed, platform, registry, enabled_predicate)
    else:
        loose_parsed = parse_function_json_fn(response_text)
        if isinstance(loose_parsed, dict):
            loose_valid = validate_tool_call_dict_fn(loose_parsed, platform, registry, enabled_predicate)
            if (
                not is_single_non_strict_object
                and loose_valid.get("ok")
                and loose_valid.get("platform_supported", True)
            ):
                return {
                    **loose_valid,
                    "reason": "non_strict_json_salvaged",
                    "repair_used": True,
                }
            if is_single_non_strict_object:
                base = {
                    "ok": False,
                    "reason": "non_strict_json_object_shape",
                    "tool_call": loose_valid.get("tool_call"),
                    "platform_supported": bool(loose_valid.get("platform_supported", True)),
                }
            else:
                base = {
                    "ok": bool(loose_valid.get("ok")),
                    "reason": str(loose_valid.get("reason") or "non_strict_json"),
                    "tool_call": loose_valid.get("tool_call"),
                    "platform_supported": bool(loose_valid.get("platform_supported", True)),
                }
        else:
            base = {"ok": False, "reason": "invalid_json"}

    if base.get("ok") and base.get("platform_supported", True):
        return {**base, "repair_used": False}

    reason = base.get("reason") or "invalid_tool_call"
    reason_detail = base.get("reason_detail")
    if isinstance(reason_detail, dict):
        detail_arg = str(reason_detail.get("arg") or "").strip()
        detail_value = str(reason_detail.get("value") or "").strip()
        detail_bits = [part for part in (detail_arg, detail_value) if part]
        if detail_bits:
            reason = f"{reason} ({': '.join(detail_bits)})"
    unsupported_only = bool(base.get("ok")) and not bool(base.get("platform_supported", True))
    if unsupported_only:
        reason = "unsupported_platform"
    base_tool = base.get("tool_call") if isinstance(base.get("tool_call"), dict) else {}
    base_tool_name = str((base_tool or {}).get("function") or "").strip()

    repaired_text = await repair_tool_call_text_fn(
        llm_client=llm_client,
        platform=platform,
        original_text=response_text,
        reason=str(reason),
        tool_index=tool_index,
        user_text=user_text or response_text,
        tool_name_hint=base_tool_name,
        platform_preamble=platform_preamble,
        max_tokens=repair_max_tokens,
    )
    if str(repaired_text).strip().upper() == "NO_TOOL":
        if unsupported_only:
            return {
                **base,
                "reason": "unsupported_platform",
                "repair_used": True,
            }
        return {"ok": False, "reason": "repair_returned_no_tool", "repair_used": True}

    repaired_candidate_text = str(repaired_text or "").strip()
    repaired_strict = parse_strict_tool_json(repaired_text)
    if repaired_strict is not None:
        repaired = validate_tool_call_dict_fn(repaired_strict, platform, registry, enabled_predicate)
    else:
        repaired_loose = parse_function_json_fn(repaired_text)
        if isinstance(repaired_loose, dict):
            repaired = {
                "ok": False,
                "reason": "non_strict_json",
                "tool_call": validate_tool_call_dict_fn(
                    repaired_loose, platform, registry, enabled_predicate
                ).get("tool_call"),
            }
        else:
            repaired = {
                "ok": False,
                "reason": "repair_returned_answer" if repaired_candidate_text else "invalid_json",
                "tool_call": base.get("tool_call"),
                "assistant_text": repaired_candidate_text,
            }
    if repaired.get("ok") and repaired.get("platform_supported", True):
        return {**repaired, "repair_used": True}
    if repaired.get("ok") and not repaired.get("platform_supported", True):
        return {
            **repaired,
            "reason": "unsupported_platform",
            "repair_used": True,
        }

    repaired_reason = repaired.get("reason") or "invalid_after_repair"
    if unsupported_only:
        return {
            **base,
            "reason": "unsupported_platform",
            "repair_used": True,
        }
    return {
        "ok": False,
        "reason": repaired_reason,
        "repair_used": True,
        "tool_call": repaired.get("tool_call"),
        "assistant_text": repaired.get("assistant_text"),
    }


def validation_failure_text(reason: str, platform: str) -> str:
    lowered = str(reason or "").strip().lower()
    if lowered == "unsupported_platform":
        return f"That action is not supported on {platform}. What should I do instead?"
    if lowered == "tool_disabled":
        return "That tool is currently disabled. What would you like me to do instead?"
    if lowered == "unknown_tool":
        return "I couldn't find a matching tool for that request. Could you rephrase what action you want?"
    return "I couldn't safely execute a tool for that request. Could you clarify the exact action?"


async def generate_recovery_text(
    *,
    llm_client: Any,
    platform: str,
    user_text: str,
    error_kind: str,
    reason: str,
    fallback: str,
    with_platform_preamble_fn: Callable[[List[Dict[str, Any]], str], List[Dict[str, Any]]],
    configured_recovery_max_tokens_fn: Callable[[], Optional[int]],
    looks_like_tool_markup_fn: Callable[[str], bool],
    parse_function_json_fn: Callable[[str], Any],
    checker_decision_prefix_re: Any,
    default_clarification: str,
    coerce_text_fn: Callable[[Any], str] = _coerce_text,
    platform_preamble: str = "",
    max_tokens: Optional[int] = None,
) -> str:
    fallback_text = str(fallback or default_clarification).strip() or str(default_clarification)
    payload = {
        "platform": platform,
        "user_message": str(user_text or ""),
        "error_kind": str(error_kind or "").strip().lower(),
        "reason": str(reason or "").strip().lower(),
    }
    prompt = (
        "Write one short user-facing recovery message.\n"
        "Rules:\n"
        "- One concise sentence.\n"
        "- Plain text only.\n"
        "- Do not mention internal systems, tools, JSON, or orchestration roles.\n"
        "- If error_kind is 'validation', ask for exactly the missing clarification needed to proceed.\n"
        "- If error_kind is 'planner_empty' or 'astraeus_empty', ask the user to restate briefly.\n"
        "- Do not include markdown."
    )
    try:
        token_limit = int(max_tokens) if max_tokens is not None else configured_recovery_max_tokens_fn()
        chat_kwargs: Dict[str, Any] = {
            "messages": with_platform_preamble_fn(
                [
                    {"role": "system", "content": prompt},
                    {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
                ],
                platform_preamble,
            ),
            "temperature": 0.2,
            "max_tokens": (max(1, int(token_limit)) if token_limit is not None else None),
            "activity": "chat",
            "cache_namespace": "hydra:hermes:recovery",
        }
        response = await llm_client.chat(**chat_kwargs)
        out = coerce_text_fn((response.get("message", {}) or {}).get("content", "")).strip()
    except Exception:
        return fallback_text

    if not out:
        return fallback_text
    if looks_like_tool_markup_fn(out) or parse_function_json_fn(out):
        return fallback_text
    match = checker_decision_prefix_re.match(out)
    if match:
        out = str(match.group(2) or "").strip()
    return out or fallback_text
