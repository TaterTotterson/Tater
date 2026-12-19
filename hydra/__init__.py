import asyncio
import json
import mimetypes
import re
import threading
import time
import uuid
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from . import hydra_doer_state as thanatos_state
from . import hydra_execution as execution
from . import hydra_common_helpers as common_helpers
from . import hydra_continuation as continuation
from . import hydra_ledger as ledger
from . import hydra_limits as limits_helpers
from . import hydra_origin_attach as origin_attach_helpers
from . import hydra_pending_interaction as pending_interaction_helpers
from . import hydra_preamble_utils as preamble_utils
from . import hydra_prompts as prompts
from . import hydra_retry_helpers as retry_helpers
from . import hydra_runtime_config as runtime_config
from . import hydra_scope as scope_helpers
from . import hydra_state_core as state_core_helpers
from . import hydra_state_store as state_store
from . import hydra_toolcall_utils as toolcall_utils
from . import hydra_tool_index as tool_index_helpers
from . import hydra_turn_utils as turn_utils
from . import hydra_validation as validation
from . import hydra_validation_flow as validation_flow
from tater.llm.decision import bundle as decision_bundle
from tater.llm.runtime import (
    TOOL_MARKUP_REPAIR_PROMPT,
    get_llm_client_from_env,
    get_tater_name,
    get_tater_personality,
    llm_structured_chat,
    looks_like_tool_markup,
    parse_function_json,
    redis_client as default_redis,
    run_llama_cpp_decision_model,
)
from tater.conversation.artifacts import (
    load_conversation_artifacts,
    save_conversation_artifacts,
)
from tater.extensions import media_tools
from tater.extensions.kernel import (
    expand_verba_platforms,
    normalize_platform,
    verba_display_name,
    verba_supports_platform,
    verba_when_to_use,
)
from tater.extensions.results import action_failure, narrate_result, normalize_verba_result, result_for_llm
from tater.extensions.hydra import (
    collect_hydra_system_prompt_fragments,
    get_hydra_memory_context_payload,
)
from tater.extensions.runtime import (
    execute_plugin_call,
    is_meta_tool,
    kernel_tool_ids as runtime_kernel_tool_ids,
    kernel_tool_purpose_hint as runtime_kernel_tool_purpose_hint,
    kernel_tool_usage_hint as runtime_kernel_tool_usage_hint,
    run_meta_tool,
)
from notify import notifier_destination_catalog
from spudex.context import terminal_request_context

TOOL_NAME_ALIASES = {
    "search_web": "websearch",
    "web_search": "websearch",
    "google_search": "websearch",
    "google_cse_search": "websearch",
    "research_web": "websearch",
    "web_research": "websearch",
    "deep_search": "websearch",
    "inspect_page": "inspect_webpage",
    "inspect_website": "inspect_webpage",
}

_KERNEL_TOOL_PURPOSE_HINTS = {
    "list_tools": "list kernel and enabled verba tools for current platform",
    "get_verba_help": "show verba usage example and guidance",
    "rewrite_text": "rewrite provided text according to natural-language instruction for downstream use",
    "read_file": "read local file contents",
    "websearch": "search the web, inspect top result pages, and synthesize an answer when enough evidence is found",
    "search_web": "alias for websearch; searches, inspects pages, and synthesizes an answer",
    "search_files": "search text across local files",
    "write_file": "write content to a local file",
    "list_directory": "list files and folders",
    "delete_file": "delete a local file",
    "inspect_webpage": "inspect and extract content from a specific webpage URL (title, summary text, links, images)",
    "download_file": "download a file from a concrete file URL after discovery/inspection (actual file retrieval)",
    "list_archive": "inspect archive entries",
    "extract_archive": "extract archives to a target directory",
    "image_describe": "describe an explicit image using an artifact_id, URL, blob, or local path",
    "audio_analyze": "understand an explicit audio clip, including speech, music, and sound events; use STT for plain transcription and do not use this as exact Shazam-style fingerprint lookup",
    "video_analyze": "understand an explicit short video clip, including actions, subjects, scene changes, and sequence",
    "attach_file": "attach an available artifact or local file, and optionally send it to a destination platform/target",
    "send_message": "queue a cross-portal notification/message only when the user explicitly asks to notify or message a destination (never for normal chat replies)",
}
_KERNEL_TOOL_USAGE_HINTS = {
    "list_tools": '{"function":"list_tools","arguments":{}}',
    "get_verba_help": '{"function":"get_verba_help","arguments":{"verba_id":"<verba_id>"}}',
    "rewrite_text": '{"function":"rewrite_text","arguments":{"instruction":"rewrite this to be funny","text":"the dog ran over the cow"}}',
    "read_file": '{"function":"read_file","arguments":{"path":"<path>"}}',
    "websearch": '{"function":"websearch","arguments":{"query":"<query>","question":"<what to answer>"}}',
    "search_web": '{"function":"search_web","arguments":{"query":"<query>","question":"<what to answer>"}}',
    "search_files": '{"function":"search_files","arguments":{"query":"<query>","path":"/"}}',
    "write_file": '{"function":"write_file","arguments":{"path":"<path>","content":"<content>"}}',
    "list_directory": '{"function":"list_directory","arguments":{"path":"<path>"}}',
    "delete_file": '{"function":"delete_file","arguments":{"path":"<path>"}}',
    "inspect_webpage": '{"function":"inspect_webpage","arguments":{"url":"https://example.com"}}',
    "download_file": '{"function":"download_file","arguments":{"url":"https://example.com/file"}}',
    "list_archive": '{"function":"list_archive","arguments":{"path":"<archive_path>"}}',
    "extract_archive": '{"function":"extract_archive","arguments":{"path":"<archive_path>","destination":"<dest_path>"}}',
    "image_describe": '{"function":"image_describe","arguments":{"artifact_id":"<artifact_id>","query":"Describe this image."}}',
    "audio_analyze": '{"function":"audio_analyze","arguments":{"artifact_id":"<artifact_id>","query":"What can you hear in this clip?"}}',
    "video_analyze": '{"function":"video_analyze","arguments":{"artifact_id":"<artifact_id>","query":"What happens in this video?"}}',
    "attach_file": '{"function":"attach_file","arguments":{"artifact_id":"<artifact_id>","message":"Attachment"}}',
    "send_message": '{"function":"send_message","arguments":{"message":"<message>"}}',
}

ASCII_ONLY_PLATFORMS = {"irc", "homeassistant", "homekit", "xbmc"}


def _hydra_plan_step_schema() -> Dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "step_id": {"type": "integer"},
            "intent": {"type": "string"},
            "nl": {"type": "string"},
            "tool_hint": {"type": "string"},
        },
        "required": ["step_id", "intent", "nl", "tool_hint"],
        "additionalProperties": False,
    }


def _hydra_pending_interaction_schema() -> Dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["none", "action_offer", "clarification"]},
            "goal": {"type": "string", "maxLength": 240},
            "tool_hint": {"type": "string", "maxLength": 80},
            "known_details": {
                "type": "array",
                "maxItems": 12,
                "items": {"type": "string", "maxLength": 180},
            },
            "missing_details": {
                "type": "array",
                "maxItems": 8,
                "items": {"type": "string", "maxLength": 120},
            },
            "choices": {
                "type": "array",
                "maxItems": 12,
                "items": {"type": "string", "maxLength": 120},
            },
            "question": {"type": "string", "maxLength": 320},
        },
        "required": [
            "kind",
            "goal",
            "tool_hint",
            "known_details",
            "missing_details",
            "choices",
            "question",
        ],
        "additionalProperties": False,
    }


def _hydra_astraeus_plan_schema() -> Dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "mode": {"type": "string", "enum": ["chat", "execute", "clarify", "reject"]},
            "relation": {
                "type": "string",
                "enum": ["standalone", "confirm", "reject", "provide_details", "modify", "chat"],
            },
            "topic": {"type": "string"},
            "topic_shift": {"type": "boolean"},
            "goal": {"type": "string"},
            "question": {"type": "string", "maxLength": 320},
            "pending_interaction": _hydra_pending_interaction_schema(),
            "steps": {"type": "array", "maxItems": 12, "items": _hydra_plan_step_schema()},
        },
        "required": ["mode", "relation", "goal", "question", "pending_interaction", "steps"],
        "additionalProperties": False,
    }


def _hydra_plan_review_schema() -> Dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "goal": {"type": "string"},
            "steps": {"type": "array", "maxItems": 12, "items": _hydra_plan_step_schema()},
        },
        "required": ["goal", "steps"],
        "additionalProperties": False,
    }
DEFAULT_CLARIFICATION = "Could you clarify exactly what you want me to do next?"
DEFAULT_MAX_ROUNDS = 0
DEFAULT_MAX_TOOL_CALLS = 0
DEFAULT_MAX_LEDGER_ITEMS = 1500
DEFAULT_RESULT_MEMORY_MAX_SETS = 6
DEFAULT_RESULT_MEMORY_MAX_ITEMS = 8
DEFAULT_ASTRAEUS_PLAN_REVIEW_ENABLED = False
DEFAULT_AUTO_CONTINUE_INCOMPLETE_FINAL_ENABLED = False
HYDRA_ASTRAEUS_PLANNING_TIMEOUT_SECONDS = 60.0
HYDRA_HERMES_FINAL_RENDER_TIMEOUT_SECONDS = 24.0
HYDRA_LLM_HOST_KEY = "tater:hydra:llm_host"
HYDRA_LLM_PORT_KEY = "tater:hydra:llm_port"
HYDRA_LLM_MODEL_KEY = "tater:hydra:llm_model"
HYDRA_LLM_PROVIDER_KEY = "tater:hydra:llm_provider"
HYDRA_LLM_PROVIDER_OPENAI_COMPATIBLE = "openai_compatible"
HYDRA_LLM_PROVIDER_LLAMA_CPP = "llama_cpp"
HYDRA_LLM_PROVIDER_LLAMA_CPP_REMOTE = "llama_cpp_remote"
CHAT_HISTORY_MAX_ITEMS_KEY = "tater:max_llm"
HYDRA_BEAST_MODE_ENABLED_KEY = "tater:hydra:beast_mode_enabled"
HYDRA_DECISION_ROUTER_MODE_KEY = "tater:hydra:decision_router:mode"
HYDRA_DECISION_ROUTER_MODEL_KEY = "tater:hydra:decision_router:model"
HYDRA_DECISION_ROUTER_CONFIDENCE_KEY = "tater:hydra:decision_router:confidence"
DEFAULT_HYDRA_DECISION_ROUTER_MODE = "active"
DEFAULT_HYDRA_DECISION_ROUTER_CONFIDENCE = decision_bundle.CONFIDENCE
HYDRA_BEAST_ROLE_IDS = (
    "ai_calls",
    "astraeus",
    "thanatos",
    "hermes",
)
HYDRA_BEAST_CONFIG_ROLE_IDS = (
    "astraeus",
    "thanatos",
    "hermes",
)
HYDRA_ROLE_LLM_KEY_PREFIX = "tater:hydra:llm:"
HYDRA_MAX_LEDGER_ITEMS_KEY = "tater:hydra:max_ledger_items"
HYDRA_ASTRAEUS_PLAN_REVIEW_ENABLED_KEY = "tater:hydra:astraeus_plan_review_enabled"
HYDRA_AUTO_CONTINUE_INCOMPLETE_FINAL_ENABLED_KEY = "tater:hydra:auto_continue_incomplete_final_enabled"
HYDRA_RESULT_MEMORY_MAX_SETS_KEY = "tater:hydra:result_memory_max_sets"
HYDRA_RESULT_MEMORY_MAX_ITEMS_KEY = "tater:hydra:result_memory_max_items"
AGENT_STATE_PROMPT_MAX_CHARS = 800
AGENT_STATE_LEDGER_MAX_CHARS = 900
HYDRA_REASONING_LEDGER_MAX_CHARS = 24000
HYDRA_REASONING_SUMMARY_MAX_CHARS = 180
RESULT_MEMORY_MAX_SETS = DEFAULT_RESULT_MEMORY_MAX_SETS
RESULT_MEMORY_MAX_ITEMS = DEFAULT_RESULT_MEMORY_MAX_ITEMS
ASTRAEUS_PLAN_REVIEW_ENABLED = DEFAULT_ASTRAEUS_PLAN_REVIEW_ENABLED
HYDRA_LEDGER_SCHEMA_VERSION = "4"

_PLATFORM_DISPLAY = {
    "webui": "WebUI",
    "macos": "macOS",
    "discord": "Discord",
    "irc": "IRC",
    "telegram": "Telegram",
    "matrix": "Matrix",
    "homeassistant": "Home Assistant",
    "meshtastic": "Meshtastic",
    "voice_core": "Voice Core",
    "little_spud": "Little Spud",
    "homekit": "HomeKit",
    "xbmc": "XBMC",
    "automation": "automation",
}

_URL_RE = re.compile(r"https?://[^\s<>)\]\"']+", flags=re.IGNORECASE)
_MINOS_DECISION_PREFIX_RE = re.compile(
    r"^\s*(CONTINUE|RETRY|ASK[\s_-]*USER|FAIL|FINAL|FINAL[\s_-]*ANSWER|RETRY[\s_-]*TOOL|NEED[\s_-]*USER[\s_-]*INFO)\s*:\s*(.*)$",
    flags=re.IGNORECASE | re.DOTALL,
)
_MEMORY_CONTEXT_DEFAULT_SUMMARY_MAX_CHARS = 2100
_CHAT_ESTIMATE_MESSAGE_OVERHEAD_TOKENS = 8
_CHAT_ESTIMATE_REQUEST_OVERHEAD_TOKENS = 16
_CHAT_ESTIMATE_STANDARD_WINDOWS = [
    2048,
    4096,
    8192,
    16384,
    32768,
    65536,
    131072,
    200000,
]
_CHAT_ESTIMATE_HIGH_CONTEXT_VERBA_KEYWORDS = {
    "jackett",
    "search",
    "crawl",
    "scrape",
    "browser",
    "inspect",
    "download",
    "rss",
    "feed",
    "news",
    "reddit",
    "github",
    "youtube",
    "index",
    "catalog",
    "query",
}
_CHAT_ESTIMATE_MEDIUM_CONTEXT_VERBA_KEYWORDS = {
    "memory",
    "calendar",
    "email",
    "mail",
    "task",
    "todo",
    "weather",
    "finance",
    "stocks",
    "translate",
    "automation",
    "schedule",
}
_CHAT_ESTIMATE_HEAVY_CORE_KEYWORDS = {
    "memory",
    "context",
    "history",
    "rss",
    "search",
    "index",
    "scheduler",
    "agent",
}
_HERMES_RENDER_MODE_ALIASES = {
    "direct": "direct",
    "default": "direct",
    "as_is": "direct",
    "asis": "direct",
    "summarize": "summarize",
    "summary": "summarize",
    "brief": "summarize",
    "rewrite": "rewrite",
    "reword": "rewrite",
    "rename": "rewrite",
    "rephrase": "rewrite",
}
_ACTIVE_CHAT_JOB_LOCK = threading.RLock()
_ACTIVE_CHAT_JOBS: Dict[str, Dict[str, Any]] = {}
_WEB_SOURCE_TOOL_IDS = {"inspect_webpage", "download_file"}
_WEB_SOURCE_QUERY_KEYS_TO_IGNORE = {
    "fbclid",
    "gclid",
    "igshid",
    "mc_cid",
    "mc_eid",
    "ref",
    "ref_src",
    "source",
}


def _canonical_web_source_url(value: Any, *, drop_query: bool = False) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    if raw.startswith("//"):
        raw = f"https:{raw}"
    try:
        parsed = urlparse(raw)
    except Exception:
        return ""
    scheme = str(parsed.scheme or "").strip().lower()
    if scheme not in {"http", "https"}:
        return ""
    host = str(parsed.hostname or "").strip().lower().strip(".")
    if not host:
        return ""
    try:
        port = parsed.port
    except Exception:
        port = None
    default_port = 80 if scheme == "http" else 443
    netloc = host if port in (None, default_port) else f"{host}:{int(port)}"

    path = str(parsed.path or "/").strip() or "/"
    path = re.sub(r"/{2,}", "/", path)
    if not path.startswith("/"):
        path = f"/{path}"
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")

    query = ""
    if not drop_query:
        try:
            pairs = parse_qsl(str(parsed.query or ""), keep_blank_values=True)
        except Exception:
            pairs = []
        filtered: List[tuple[str, str]] = []
        for key, value in pairs:
            token = str(key or "").strip()
            if not token:
                continue
            lowered = token.lower()
            if lowered.startswith("utm_") or lowered in _WEB_SOURCE_QUERY_KEYS_TO_IGNORE:
                continue
            filtered.append((token, str(value or "").strip()))
        if filtered:
            filtered.sort(key=lambda item: (item[0], item[1]))
            query = urlencode(filtered, doseq=True)

    return urlunparse((scheme, netloc, path, "", query, ""))


def _canonical_web_source_page(value: Any) -> str:
    return _canonical_web_source_url(value, drop_query=True)


def _tool_call_primary_web_url(tool_call: Optional[Dict[str, Any]]) -> str:
    if not isinstance(tool_call, dict):
        return ""
    func = _canonical_tool_name(str(tool_call.get("function") or "").strip())
    if func not in _WEB_SOURCE_TOOL_IDS:
        return ""
    args = tool_call.get("arguments") if isinstance(tool_call.get("arguments"), dict) else {}
    for key in ("url", "source_url", "link"):
        normalized = _canonical_web_source_url(args.get(key))
        if normalized:
            return normalized
    return ""


def _hydra_role_llm_key(role: str, field: str) -> str:
    return f"{HYDRA_ROLE_LLM_KEY_PREFIX}{str(role or '').strip()}:{str(field or '').strip()}"


def _task_name_from_text(text: Any, *, fallback: str = "Hydra task") -> str:
    raw = str(text or "").strip()
    if not raw:
        return fallback
    cleaned = re.sub(r"^\s*(?:please\s+)?(?:can you|could you|would you|will you)\s+", "", raw, flags=re.IGNORECASE).strip()
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    if not cleaned:
        return fallback
    if len(cleaned) > 72:
        cleaned = cleaned[:69].rstrip() + "..."
    return cleaned


def _build_hydra_llm_endpoint(host: Any, port: Any) -> str:
    raw_host = str(host or "").strip()
    raw_port = str(port or "").strip()
    if not raw_host:
        return ""

    candidate = raw_host if raw_host.startswith(("http://", "https://")) else f"http://{raw_host}"
    parsed = urlparse(candidate)
    hostname = str(parsed.hostname or "").strip()
    if not hostname:
        return ""

    resolved_port = raw_port or (str(parsed.port) if parsed.port is not None else "")
    if resolved_port:
        try:
            port_int = int(str(resolved_port).strip())
        except Exception:
            return ""
        if port_int < 1 or port_int > 65535:
            return ""
        netloc = f"{hostname}:{port_int}"
    else:
        netloc = hostname

    return urlunparse((parsed.scheme or "http", netloc, "", "", "", "")).rstrip("/")


def _normalize_hydra_llm_provider(value: Any) -> str:
    token = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    if token in {
        "llama_cpp_remote",
        "llama.cpp_remote",
        "llamacpp_remote",
        "llama_remote",
        "remote_llama_cpp",
        "remote_llamacpp",
        "gguf_remote",
    }:
        return HYDRA_LLM_PROVIDER_LLAMA_CPP_REMOTE
    if token in {"llama", "llamacpp", "llama_cpp", "llama.cpp", "gguf", "llama_cpp_python", "llama-cpp-python"}:
        return HYDRA_LLM_PROVIDER_LLAMA_CPP
    return HYDRA_LLM_PROVIDER_OPENAI_COMPATIBLE


def _is_local_hydra_llm_provider(provider: Any) -> bool:
    return _normalize_hydra_llm_provider(provider) == HYDRA_LLM_PROVIDER_LLAMA_CPP


def _is_llama_cpp_hydra_llm_provider(provider: Any) -> bool:
    return _normalize_hydra_llm_provider(provider) in {
        HYDRA_LLM_PROVIDER_LLAMA_CPP,
        HYDRA_LLM_PROVIDER_LLAMA_CPP_REMOTE,
    }


def _normalize_llama_cpp_slot(value: Any) -> int:
    raw = "" if value is None else str(value).strip().lower()
    if not raw or raw in {"auto", "default", "none"}:
        return -1
    try:
        parsed = int(float(raw))
    except Exception:
        return -1
    return parsed if parsed >= 0 else -1


class _HydraLLMClientPool:
    def __init__(self, *, role_clients: Dict[str, Any], owned_clients: List[Any], beast_mode_enabled: bool) -> None:
        self.role_clients = dict(role_clients or {})
        self._owned_clients = list(owned_clients or [])
        self.beast_mode_enabled = bool(beast_mode_enabled)

    def client_for(self, role: str, default: Any) -> Any:
        client = self.role_clients.get(str(role or "").strip())
        return client if client is not None else default

    async def aclose(self) -> None:
        seen: set[int] = set()
        for client in self._owned_clients:
            ident = id(client)
            if ident in seen:
                continue
            seen.add(ident)
            close_fn = getattr(client, "aclose", None)
            if callable(close_fn):
                try:
                    await close_fn()
                except Exception:
                    pass


async def _build_hydra_llm_client_pool(
    *,
    base_llm_client: Any,
    redis_client: Any,
) -> _HydraLLMClientPool:
    role_clients: Dict[str, Any] = {role: base_llm_client for role in HYDRA_BEAST_ROLE_IDS}
    owned_clients: List[Any] = []
    r = redis_client or default_redis
    def _safe_get_text(key: str) -> str:
        try:
            return str(r.get(key) or "").strip() if r is not None else ""
        except Exception:
            return ""

    beast_mode_enabled = _status_bool(_safe_get_text(HYDRA_BEAST_MODE_ENABLED_KEY), default=False)
    if not beast_mode_enabled:
        return _HydraLLMClientPool(
            role_clients=role_clients,
            owned_clients=owned_clients,
            beast_mode_enabled=False,
        )
    missing_or_invalid_roles: List[str] = []

    base_client_host = str(getattr(base_llm_client, "host", "") or "").rstrip("/")
    base_client_model = str(getattr(base_llm_client, "model", "") or "").strip()
    base_client_api_key = str(getattr(base_llm_client, "api_key", "") or "").strip()
    base_client_provider = _normalize_hydra_llm_provider(getattr(base_llm_client, "provider", ""))
    base_client_llama_cpp_slot = _normalize_llama_cpp_slot(getattr(base_llm_client, "llama_cpp_slot", -1))
    shared_clients: Dict[tuple, Any] = {}

    for role in HYDRA_BEAST_CONFIG_ROLE_IDS:
        raw_provider = _safe_get_text(_hydra_role_llm_key(role, "provider"))
        if not raw_provider or raw_provider.strip().lower().replace("-", "_").replace(" ", "_") in {
            "base",
            "same_as_base",
            "use_base",
        }:
            role_clients[role] = base_llm_client
            continue
        role_provider = _normalize_hydra_llm_provider(raw_provider)
        raw_host = _safe_get_text(_hydra_role_llm_key(role, "host"))
        raw_port = _safe_get_text(_hydra_role_llm_key(role, "port"))
        raw_model = _safe_get_text(_hydra_role_llm_key(role, "model"))
        raw_api_key = _safe_get_text(_hydra_role_llm_key(role, "api_key"))
        raw_llama_cpp_slot = _safe_get_text(_hydra_role_llm_key(role, "llama_cpp_slot"))
        role_llama_cpp_slot = _normalize_llama_cpp_slot(raw_llama_cpp_slot)
        if _is_local_hydra_llm_provider(role_provider):
            if not raw_model:
                missing_or_invalid_roles.append(role)
                continue
            if (
                base_client_provider == role_provider
                and raw_model == base_client_model
                and (not _is_llama_cpp_hydra_llm_provider(role_provider) or role_llama_cpp_slot == base_client_llama_cpp_slot)
            ):
                role_clients[role] = base_llm_client
                continue

            signature = (
                role_provider,
                "",
                str(raw_model).strip(),
                str(role_llama_cpp_slot) if _is_llama_cpp_hydra_llm_provider(role_provider) else "",
            )
            existing = shared_clients.get(signature)
            if existing is not None:
                role_clients[role] = existing
                continue

            try:
                client_kwargs = {"provider": role_provider, "host": "", "model": raw_model}
                if _is_llama_cpp_hydra_llm_provider(role_provider):
                    client_kwargs["llama_cpp_slot"] = role_llama_cpp_slot
                client = get_llm_client_from_env(**client_kwargs)
            except Exception:
                missing_or_invalid_roles.append(role)
                continue

            shared_clients[signature] = client
            owned_clients.append(client)
            role_clients[role] = client
            continue

        endpoint = _build_hydra_llm_endpoint(raw_host, raw_port)
        if not endpoint or not raw_model:
            missing_or_invalid_roles.append(role)
            continue

        endpoint_key = endpoint.rstrip("/")
        base_host_no_v1 = base_client_host[:-3].rstrip("/") if base_client_host.endswith("/v1") else base_client_host
        if (
            base_client_model
            and raw_model == base_client_model
            and (not raw_api_key or raw_api_key == base_client_api_key)
            and endpoint_key in {base_client_host, base_host_no_v1}
            and (not _is_llama_cpp_hydra_llm_provider(role_provider) or role_llama_cpp_slot == base_client_llama_cpp_slot)
        ):
            role_clients[role] = base_llm_client
            continue

        signature = (
            role_provider,
            endpoint_key,
            str(raw_model).strip(),
            raw_api_key,
            str(role_llama_cpp_slot) if _is_llama_cpp_hydra_llm_provider(role_provider) else "",
        )
        existing = shared_clients.get(signature)
        if existing is not None:
            role_clients[role] = existing
            continue

        try:
            client_kwargs = {"provider": role_provider, "host": endpoint, "model": raw_model, "api_key": raw_api_key}
            if _is_llama_cpp_hydra_llm_provider(role_provider):
                client_kwargs["llama_cpp_slot"] = role_llama_cpp_slot
            client = get_llm_client_from_env(**client_kwargs)
        except Exception:
            missing_or_invalid_roles.append(role)
            continue

        shared_clients[signature] = client
        owned_clients.append(client)
        role_clients[role] = client

    if missing_or_invalid_roles:
        raise RuntimeError(
            "Hydra LLM is not configured. Open Settings > Models and set a base provider, endpoint if required, and model."
        )

    return _HydraLLMClientPool(
        role_clients=role_clients,
        owned_clients=owned_clients,
        beast_mode_enabled=True,
    )


def _register_active_chat_job(
    *,
    platform: str,
    scope: str,
    origin: Optional[Dict[str, Any]],
    task_name: str = "",
) -> str:
    job_id = str(uuid.uuid4())
    platform_value = normalize_platform(platform)
    scope_value = str(scope or "").strip()
    origin_payload = dict(origin) if isinstance(origin, dict) else {}
    source_value = str(
        origin_payload.get("platform")
        or origin_payload.get("source")
        or platform_value
    ).strip()
    task_name_value = _task_name_from_text(task_name, fallback="Hydra task")
    with _ACTIVE_CHAT_JOB_LOCK:
        _ACTIVE_CHAT_JOBS[job_id] = {
            "id": job_id,
            "platform": platform_value,
            "scope": scope_value,
            "source": source_value,
            "task_name": task_name_value,
            "current_tool": "",
            "started_at": time.time(),
        }
    return job_id


def _unregister_active_chat_job(job_id: str) -> None:
    with _ACTIVE_CHAT_JOB_LOCK:
        _ACTIVE_CHAT_JOBS.pop(str(job_id or "").strip(), None)


def _set_active_chat_job_task_name(job_id: str, task_name: Any) -> None:
    token = str(job_id or "").strip()
    if not token:
        return
    value = _task_name_from_text(task_name, fallback="")
    if not value:
        return
    with _ACTIVE_CHAT_JOB_LOCK:
        row = _ACTIVE_CHAT_JOBS.get(token)
        if isinstance(row, dict):
            row["task_name"] = value


def _set_active_chat_job_current_tool(job_id: str, tool_name: Any) -> None:
    token = str(job_id or "").strip()
    if not token:
        return
    value = _short_text(" ".join(str(tool_name or "").split()), limit=96)
    with _ACTIVE_CHAT_JOB_LOCK:
        row = _ACTIVE_CHAT_JOBS.get(token)
        if isinstance(row, dict):
            row["current_tool"] = value


def _active_chat_job_tool_label(*, tool_call: Optional[Dict[str, Any]], registry: Dict[str, Any]) -> str:
    if not isinstance(tool_call, dict):
        return ""
    canonical_name = _canonical_tool_name(str(tool_call.get("function") or "").strip())
    if not canonical_name:
        return ""
    plugin = (registry or {}).get(canonical_name) if isinstance(registry, dict) else None
    if plugin is not None:
        pretty = str(verba_display_name(plugin) or "").strip()
        if pretty:
            return _short_text(pretty, limit=96)
    return _short_text(canonical_name, limit=96)


def get_active_chat_jobs_count(*, platform: Optional[str] = None) -> int:
    platform_filter = normalize_platform(platform) if str(platform or "").strip() else ""
    with _ACTIVE_CHAT_JOB_LOCK:
        if not platform_filter:
            return len(_ACTIVE_CHAT_JOBS)
        count = 0
        for row in _ACTIVE_CHAT_JOBS.values():
            if normalize_platform(row.get("platform")) == platform_filter:
                count += 1
        return count


def get_active_chat_jobs_snapshot(*, platform: Optional[str] = None) -> List[Dict[str, Any]]:
    platform_filter = normalize_platform(platform) if str(platform or "").strip() else ""
    with _ACTIVE_CHAT_JOB_LOCK:
        rows = [dict(row) for row in _ACTIVE_CHAT_JOBS.values() if isinstance(row, dict)]
    if platform_filter:
        rows = [row for row in rows if normalize_platform(row.get("platform")) == platform_filter]
    rows.sort(key=lambda row: float(row.get("started_at") or 0.0))
    return rows


def _normalize_tool_call_for_user_request(
    *,
    tool_call: Dict[str, Any],
    registry: Dict[str, Any],
    user_text: str,
) -> Dict[str, Any]:
    return toolcall_utils.normalize_tool_call_for_user_request(
        tool_call=tool_call,
        registry=registry,
        user_text=user_text,
        canonical_tool_name_fn=_canonical_tool_name,
        parse_function_json_fn=parse_function_json,
    )


_SEND_MESSAGE_TARGET_KEYS: tuple[str, ...] = (
    "channel_id",
    "channel",
    "guild_id",
    "room_id",
    "room_alias",
    "chat_id",
    "scope",
    "device_id",
    "node_id",
    "destination",
)

_SEND_MESSAGE_PLATFORM_ALIASES: Dict[str, str] = {
    "discord": "discord",
    "irc": "irc",
    "matrix": "matrix",
    "telegram": "telegram",
    "meshtastic": "meshtastic",
    "mesh": "meshtastic",
    "homeassistant": "homeassistant",
    "home assistant": "homeassistant",
    "ntfy": "ntfy",
    "webui": "webui",
    "web ui": "webui",
    "macos": "macos",
    "mac os": "macos",
    "my mac": "macos",
    "little_spud": "little_spud",
    "little spud": "little_spud",
    "little-spud": "little_spud",
    "little_spuds": "little_spud",
    "little spuds": "little_spud",
    "little-spuds": "little_spud",
}


def _send_message_targets_from_args(args: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    if not isinstance(args, dict):
        return out
    nested = args.get("targets") if isinstance(args.get("targets"), dict) else {}
    for key in _SEND_MESSAGE_TARGET_KEYS:
        nested_value = str((nested or {}).get(key) or "").strip()
        if nested_value:
            out[key] = nested_value
            continue
        direct_value = str(args.get(key) or "").strip()
        if direct_value:
            out[key] = direct_value
    return out


def _send_message_normalize_platform_alias(value: Any) -> str:
    token = str(value or "").strip().lower()
    if not token:
        return ""
    token = " ".join(token.replace("_", " ").replace("-", " ").split())
    return _SEND_MESSAGE_PLATFORM_ALIASES.get(token, token)


def _send_message_normalize_targets_payload(payload: Any) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if not isinstance(payload, dict):
        return out
    for key in _SEND_MESSAGE_TARGET_KEYS:
        text = str(payload.get(key) or "").strip()
        if text:
            out[key] = text
    return out


def _delivery_origin_defaults(origin: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    base = origin if isinstance(origin, dict) else {}
    platform_token = _send_message_normalize_platform_alias(
        normalize_platform(base.get("platform")) or base.get("platform")
    )
    targets = _send_message_normalize_targets_payload(base)
    return {
        "platform": platform_token,
        "targets": targets,
    }


def _delivery_catalog_snapshot(*, limit_per_platform: int = 8) -> List[Dict[str, Any]]:
    try:
        payload = notifier_destination_catalog(
            redis_client=default_redis,
            platform=None,
            limit=max(1, min(80, int(limit_per_platform))),
        )
    except Exception:
        payload = {}

    rows = payload.get("platforms") if isinstance(payload.get("platforms"), list) else []
    out: List[Dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        platform_token = _send_message_normalize_platform_alias(row.get("platform"))
        if not platform_token:
            continue
        entry: Dict[str, Any] = {
            "platform": platform_token,
            "requires_target": bool(row.get("requires_target")),
            "destinations": [],
        }
        destinations = row.get("destinations") if isinstance(row.get("destinations"), list) else []
        compact_destinations: List[Dict[str, Any]] = []
        for item in destinations[: max(1, min(16, int(limit_per_platform)))]:
            if not isinstance(item, dict):
                continue
            label = str(item.get("label") or "").strip()
            targets = _send_message_normalize_targets_payload(item.get("targets"))
            if not label and not targets:
                continue
            compact: Dict[str, Any] = {}
            if label:
                compact["label"] = label
            if targets:
                compact["targets"] = targets
            compact_destinations.append(compact)
        entry["destinations"] = compact_destinations
        out.append(entry)
    return out


def _delivery_resolution_from_llm_payload(payload: Any) -> Dict[str, Any]:
    if not isinstance(payload, dict):
        return {}
    out: Dict[str, Any] = {}
    platform_token = _send_message_normalize_platform_alias(payload.get("platform"))
    if platform_token:
        out["platform"] = platform_token
    targets = _send_message_normalize_targets_payload(payload.get("targets"))
    if targets:
        out["targets"] = targets
    message = str(payload.get("message") or payload.get("content") or "").strip()
    if message:
        out["message"] = message
    return out


async def _llm_resolve_delivery_intent(
    *,
    llm_client: Any,
    func: str,
    user_text: str,
    args: Dict[str, Any],
    origin: Optional[Dict[str, Any]],
    platform: str,
    platform_preamble: str,
    max_tokens: Optional[int],
) -> Dict[str, Any]:
    if llm_client is None or not hasattr(llm_client, "chat"):
        return {}

    payload = {
        "tool_function": str(func or "").strip(),
        "current_platform": str(platform or "").strip(),
        "user_message": str(user_text or "").strip(),
        "current_arguments": dict(args or {}),
        "origin_defaults": _delivery_origin_defaults(origin),
        "known_destinations": _delivery_catalog_snapshot(limit_per_platform=8),
    }
    system_prompt = (
        "You resolve delivery routing for send_message and attach_file.\n"
        "Return exactly ONE strict JSON object with this shape:\n"
        "{\"platform\":\"\",\"targets\":{},\"message\":\"\"}\n"
        "Rules:\n"
        "- No prose, no markdown, no code fences.\n"
        "- Use platform only when the user clearly specifies a destination platform/room.\n"
        "- If destination is unclear, keep platform empty and targets empty.\n"
        "- Do NOT treat product names as destinations unless explicitly requested as destination.\n"
        "- Use known destination targets when possible; never invent opaque IDs.\n"
        "- For send_message, message should be the content to deliver (without routing words).\n"
        "- For attach_file, message may be empty unless a caption/note is clearly requested."
    )
    messages: List[Dict[str, Any]] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
    ]
    messages = _with_platform_preamble(messages, platform_preamble=platform_preamble)
    try:
        resp = await llm_structured_chat(
            llm_client,
            messages=messages,
            native_system_prompt=(
                "Resolve delivery routing for the supplied send_message or attach_file request. Use a destination platform "
                "or room only when the user clearly specifies it, prefer known destination targets, and never invent opaque "
                "IDs. For send_message, separate the content to deliver from routing words; for attach_file, include a message "
                "only when a caption or note is clearly requested. Leave platform and targets empty when destination is unclear."
            ),
            schema={
                "type": "object",
                "properties": {
                    "platform": {"type": "string"},
                    "targets": {"type": "object", "additionalProperties": True},
                    "message": {"type": "string"},
                },
                "required": ["platform", "targets", "message"],
                "additionalProperties": False,
            },
            function_name="submit_delivery_routing",
            temperature=0.0,
            activity="execution",
            cache_namespace="hydra:thanatos:delivery",
            **_chat_with_optional_max_tokens_kwargs(
                max_tokens=max_tokens,
                minimum=120,
                fallback=320,
                maximum=700,
            ),
        )
    except Exception:
        return {}

    raw = str((resp.get("message", {}) or {}).get("content", "")).strip()
    parsed = _first_json_object(raw)
    return _delivery_resolution_from_llm_payload(parsed)

async def _llm_enrich_tool_call_for_user_request(
    *,
    llm_client: Any,
    tool_call: Dict[str, Any],
    user_text: str,
    platform: str,
    origin: Optional[Dict[str, Any]] = None,
    scope: str = "",
    history_messages: Optional[List[Dict[str, Any]]] = None,
    context: Optional[Dict[str, Any]] = None,
    platform_preamble: str = "",
    max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    del scope, history_messages, context

    if not isinstance(tool_call, dict):
        return tool_call
    func = _canonical_tool_name(str(tool_call.get("function") or "").strip())
    if func not in {"attach_file", "send_message"}:
        return tool_call

    args = dict(tool_call.get("arguments") or {}) if isinstance(tool_call.get("arguments"), dict) else {}
    merged = dict(args or {})
    existing_platform_raw = str(merged.get("platform") or "").strip()
    if existing_platform_raw:
        merged["platform"] = _send_message_normalize_platform_alias(
            normalize_platform(existing_platform_raw) or existing_platform_raw
        )

    origin_defaults = _delivery_origin_defaults(origin)
    llm_resolution = await _llm_resolve_delivery_intent(
        llm_client=llm_client,
        func=func,
        user_text=str(user_text or ""),
        args=merged,
        origin=origin,
        platform=platform,
        platform_preamble=platform_preamble,
        max_tokens=max_tokens,
    )

    existing_targets = _send_message_targets_from_args(merged)
    existing_platform = str(merged.get("platform") or "").strip()
    llm_platform = str(llm_resolution.get("platform") or "").strip()
    origin_platform = str(origin_defaults.get("platform") or "").strip()

    resolved_platform = ""
    if llm_platform:
        resolved_platform = llm_platform
    elif existing_platform and existing_targets:
        resolved_platform = existing_platform
    elif origin_platform:
        resolved_platform = origin_platform
    elif existing_platform:
        resolved_platform = existing_platform

    if resolved_platform:
        merged["platform"] = resolved_platform
    else:
        merged.pop("platform", None)

    merged_targets = _send_message_targets_from_args(merged)
    if not merged_targets:
        merged_targets = _send_message_normalize_targets_payload(llm_resolution.get("targets"))
    if not merged_targets and resolved_platform and resolved_platform == origin_platform:
        merged_targets = _send_message_normalize_targets_payload(origin_defaults.get("targets"))

    for key in _SEND_MESSAGE_TARGET_KEYS:
        merged.pop(key, None)
    if merged_targets:
        merged["targets"] = merged_targets
    else:
        merged.pop("targets", None)

    llm_message = str(llm_resolution.get("message") or "").strip()
    existing_message = str(merged.get("message") or merged.get("content") or "").strip()
    if func == "send_message":
        if llm_message and (not existing_message or existing_message == str(user_text or "").strip()):
            merged["message"] = llm_message
        elif not existing_message:
            merged["message"] = llm_message or str(user_text or "").strip()
    else:
        has_delivery_intent = bool(str(merged.get("platform") or "").strip() or merged_targets)
        if llm_message and not existing_message:
            merged["message"] = llm_message
        if has_delivery_intent and not str(merged.get("message") or merged.get("content") or "").strip():
            merged["message"] = "Attachment"

    return {"function": func, "arguments": merged}


def _plugin_tool_id_for_call(tool_call: Optional[Dict[str, Any]], registry: Dict[str, Any]) -> str:
    return toolcall_utils.plugin_tool_id_for_call(
        tool_call,
        registry,
        canonical_tool_name_fn=_canonical_tool_name,
        is_meta_tool_fn=is_meta_tool,
    )


def _normalize_abs_path(value: Any) -> str:
    return runtime_config.normalize_abs_path(value)


def _redis_config_non_negative_int(
    key: str,
    default: int,
    *,
    redis_client: Any = None,
) -> int:
    return runtime_config.redis_config_non_negative_int(
        key,
        default,
        redis_client=(redis_client or default_redis),
        coerce_non_negative_int_fn=_coerce_non_negative_int,
    )


def _redis_config_positive_int(
    key: str,
    default: int,
    *,
    redis_client: Any = None,
) -> int:
    return runtime_config.redis_config_positive_int(
        key,
        default,
        redis_client=(redis_client or default_redis),
        redis_config_non_negative_int_fn=_redis_config_non_negative_int,
    )


def _redis_config_bool(
    key: str,
    default: bool,
    *,
    redis_client: Any = None,
) -> bool:
    try:
        raw = (redis_client or default_redis).get(key)
    except Exception:
        return bool(default)
    if raw is None:
        return bool(default)
    token = str(raw).strip().lower()
    if token in {"1", "true", "yes", "on", "enabled"}:
        return True
    if token in {"0", "false", "no", "off", "disabled"}:
        return False
    return bool(default)


def _configured_max_ledger_items(redis_client: Any = None) -> int:
    return runtime_config.configured_positive_int(
        redis_client=(redis_client or default_redis),
        key=HYDRA_MAX_LEDGER_ITEMS_KEY,
        default=DEFAULT_MAX_LEDGER_ITEMS,
        redis_config_positive_int_fn=_redis_config_positive_int,
    )


def _configured_chat_history_max_items(redis_client: Any = None) -> int:
    value = _redis_config_non_negative_int(
        CHAT_HISTORY_MAX_ITEMS_KEY,
        0,
        redis_client=(redis_client or default_redis),
    )
    return max(0, min(200, int(value)))


def _configured_astraeus_plan_review_enabled(redis_client: Any = None) -> bool:
    global ASTRAEUS_PLAN_REVIEW_ENABLED
    ASTRAEUS_PLAN_REVIEW_ENABLED = _redis_config_bool(
        HYDRA_ASTRAEUS_PLAN_REVIEW_ENABLED_KEY,
        DEFAULT_ASTRAEUS_PLAN_REVIEW_ENABLED,
        redis_client=(redis_client or default_redis),
    )
    return bool(ASTRAEUS_PLAN_REVIEW_ENABLED)


def _configured_auto_continue_incomplete_final_enabled(redis_client: Any = None) -> bool:
    return _redis_config_bool(
        HYDRA_AUTO_CONTINUE_INCOMPLETE_FINAL_ENABLED_KEY,
        DEFAULT_AUTO_CONTINUE_INCOMPLETE_FINAL_ENABLED,
        redis_client=(redis_client or default_redis),
    )


def _configured_decision_router(redis_client: Any = None) -> Dict[str, Any]:
    try:
        enabled = decision_bundle.enabled(redis_client or default_redis)
    except Exception:
        enabled = False
    return {"mode": "active" if enabled else "off", "model": decision_bundle.MODEL_ID,
            "confidence": decision_bundle.CONFIDENCE}


def _normalize_token_limit(
    value: Optional[int],
    *,
    minimum: int = 1,
    fallback: Optional[int] = None,
    maximum: Optional[int] = None,
) -> Optional[int]:
    if value is None:
        return None
    try:
        parsed = int(value)
    except Exception:
        parsed = int(fallback if fallback is not None else minimum)
    if parsed <= 0 and fallback is not None:
        parsed = int(fallback)
    parsed = max(int(minimum), parsed)
    if maximum is not None:
        parsed = min(int(maximum), parsed)
    return parsed

def _chat_with_optional_max_tokens_kwargs(
    *,
    max_tokens: Optional[int],
    minimum: int = 1,
    fallback: Optional[int] = None,
    maximum: Optional[int] = None,
) -> Dict[str, Any]:
    token_limit = _normalize_token_limit(
        max_tokens,
        minimum=minimum,
        fallback=fallback,
        maximum=maximum,
    )
    if token_limit is None:
        return {"max_tokens": None}
    return {"max_tokens": int(token_limit)}


def _configured_result_memory_max_sets(redis_client: Any = None) -> int:
    global RESULT_MEMORY_MAX_SETS
    value = runtime_config.configured_positive_int(
        redis_client=(redis_client or default_redis),
        key=HYDRA_RESULT_MEMORY_MAX_SETS_KEY,
        default=DEFAULT_RESULT_MEMORY_MAX_SETS,
        redis_config_positive_int_fn=_redis_config_positive_int,
    )
    RESULT_MEMORY_MAX_SETS = max(1, min(24, int(value)))
    return RESULT_MEMORY_MAX_SETS


def _configured_result_memory_max_items(redis_client: Any = None) -> int:
    global RESULT_MEMORY_MAX_ITEMS
    value = runtime_config.configured_positive_int(
        redis_client=(redis_client or default_redis),
        key=HYDRA_RESULT_MEMORY_MAX_ITEMS_KEY,
        default=DEFAULT_RESULT_MEMORY_MAX_ITEMS,
        redis_config_positive_int_fn=_redis_config_positive_int,
    )
    RESULT_MEMORY_MAX_ITEMS = max(1, min(16, int(value)))
    return RESULT_MEMORY_MAX_ITEMS


def _coerce_text(content: Any) -> str:
    return common_helpers.coerce_text(content)


def _contains_tool_json_pattern(text: str) -> bool:
    return preamble_utils.contains_tool_json_pattern(text)


def _sanitize_platform_preamble(platform: str, platform_preamble: Any) -> str:
    return preamble_utils.sanitize_platform_preamble(
        platform,
        platform_preamble,
        coerce_text_fn=_coerce_text,
        ascii_only_platforms=ASCII_ONLY_PLATFORMS,
        looks_like_tool_markup_fn=looks_like_tool_markup,
        parse_strict_tool_json_fn=_parse_strict_tool_json,
        parse_function_json_fn=parse_function_json,
        contains_tool_json_pattern_fn=_contains_tool_json_pattern,
    )


def _with_platform_preamble(
    messages: List[Dict[str, Any]],
    *,
    platform_preamble: str,
) -> List[Dict[str, Any]]:
    return preamble_utils.with_platform_preamble(
        messages,
        platform_preamble=platform_preamble,
    )


def _clean_scope_text(value: Any) -> str:
    return scope_helpers.clean_scope_text(
        value,
        coerce_text_fn=_coerce_text,
        short_text_fn=_short_text,
    )


def _scope_is_generic(scope: str) -> bool:
    return scope_helpers.scope_is_generic(scope)


def _unknown_scope(platform: str, origin: Optional[Dict[str, Any]]) -> str:
    return scope_helpers.unknown_scope(
        platform,
        origin,
        normalize_platform_fn=normalize_platform,
    )


def _derive_scope_from_origin(platform: str, origin: Optional[Dict[str, Any]]) -> str:
    return scope_helpers.derive_scope_from_origin(
        platform,
        origin,
        normalize_platform_fn=normalize_platform,
        clean_scope_text_fn=_clean_scope_text,
        scope_is_generic_fn=_scope_is_generic,
        unknown_scope_fn=_unknown_scope,
    )


def _resolve_hydra_scope(platform: str, scope: Any, origin: Optional[Dict[str, Any]]) -> str:
    return scope_helpers.resolve_hydra_scope(
        platform,
        scope,
        origin,
        normalize_platform_fn=normalize_platform,
        clean_scope_text_fn=_clean_scope_text,
        scope_is_generic_fn=_scope_is_generic,
        derive_scope_from_origin_fn=_derive_scope_from_origin,
    )


def _memory_context_payload(
    *,
    redis_client: Any,
    platform: str,
    scope: str,
    origin: Optional[Dict[str, Any]],
    user_text: str = "",
    request_text: str = "",
) -> Dict[str, Any]:
    return get_hydra_memory_context_payload(
        platform=platform,
        scope=scope,
        origin=origin,
        redis_client=redis_client,
        user_text=str(user_text or ""),
        request_text=str(request_text or ""),
    )


def _tool_memory_context_payload(memory_context_payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not isinstance(memory_context_payload, dict) or not memory_context_payload:
        return {}

    out: Dict[str, Any] = {}
    user_ctx = memory_context_payload.get("user") if isinstance(memory_context_payload.get("user"), dict) else {}
    if isinstance(user_ctx, dict) and user_ctx:
        user_out: Dict[str, Any] = {}
        for key in ("person_name", "display_name", "user_id", "person_id", "source_user_id"):
            value = _coerce_text(user_ctx.get(key)).strip()
            if value:
                user_out[key] = value
        if user_out:
            out["user"] = user_out

    room_ctx = memory_context_payload.get("room") if isinstance(memory_context_payload.get("room"), dict) else {}
    if isinstance(room_ctx, dict) and room_ctx:
        room_out: Dict[str, Any] = {}
        for key in ("room_name", "area_name", "room_id", "area_id"):
            value = _coerce_text(room_ctx.get(key)).strip()
            if value:
                room_out[key] = value
        summary = _coerce_text(room_ctx.get("summary")).strip()
        if summary:
            room_out["summary"] = summary
        if room_out:
            out["room"] = room_out

    return out


def _core_system_prompt_fragments(
    *,
    role: str,
    platform: str,
    scope: str,
    origin: Optional[Dict[str, Any]],
    redis_client: Any,
    memory_context_payload: Optional[Dict[str, Any]],
    user_text: str = "",
    request_text: str = "",
) -> List[str]:
    out: List[str] = []
    if str(role or "").strip().lower() in {"chat", "hermes", "memory_context", ""}:
        speaker_prompt = origin_attach_helpers.current_speaker_prompt(origin)
        if speaker_prompt:
            out.append(speaker_prompt)
        try:
            from tater.identity import people as people_identity

            person_instruction = people_identity.person_instruction_prompt_from_origin(origin)
        except Exception:
            person_instruction = ""
        if person_instruction:
            out.append(person_instruction)

    fragments = collect_hydra_system_prompt_fragments(
        role=role,
        platform=platform,
        scope=scope,
        origin=origin,
        redis_client=redis_client,
        memory_context=memory_context_payload,
        user_text=str(user_text or ""),
        request_text=str(request_text or ""),
    )
    seen: set[str] = set(out)
    for item in fragments:
        text = _coerce_text(item).strip()
        if not text or text in seen:
            continue
        seen.add(text)
        out.append(text)
    return out


def _core_system_prompt_message(
    *,
    role: str,
    platform: str,
    scope: str,
    origin: Optional[Dict[str, Any]],
    redis_client: Any,
    memory_context_payload: Optional[Dict[str, Any]],
    user_text: str = "",
    request_text: str = "",
) -> str:
    merged: List[str] = []
    for fragment in _core_system_prompt_fragments(
        role=role,
        platform=platform,
        scope=scope,
        origin=origin,
        redis_client=redis_client,
        memory_context_payload=memory_context_payload,
        user_text=user_text,
        request_text=request_text,
    ):
        merged.append(fragment)
    if role != "memory_context":
        for fragment in _core_system_prompt_fragments(
            role="memory_context",
            platform=platform,
            scope=scope,
            origin=origin,
            redis_client=redis_client,
            memory_context_payload=memory_context_payload,
            user_text=user_text,
            request_text=request_text,
        ):
            if fragment not in merged:
                merged.append(fragment)
    return "\n\n".join(merged).strip()


def _coerce_non_negative_int(value: Any, default: int) -> int:
    return limits_helpers.coerce_non_negative_int(value, default)


def resolve_agent_limits(
    redis_client: Any = None,
    *,
    max_rounds: Optional[int] = None,
    max_tool_calls: Optional[int] = None,
) -> tuple[int, int]:
    del redis_client, max_rounds, max_tool_calls
    return 0, 0


def _canonical_tool_name(name: str) -> str:
    return toolcall_utils.canonical_tool_name(
        name,
        tool_name_aliases=TOOL_NAME_ALIASES,
    )


def _looks_like_invalid_tool_call_text(text: str) -> bool:
    return toolcall_utils.looks_like_invalid_tool_call_text(text)


def _tool_purpose(plugin: Any) -> str:
    return tool_index_helpers.tool_purpose(
        plugin,
        plugin_when_to_use_fn=verba_when_to_use,
    )


def _plugin_usage_text(plugin: Any) -> str:
    usage = str(getattr(plugin, "usage", "") or "").strip()
    if usage:
        return " ".join(usage.split())
    plugin_id = str(getattr(plugin, "name", "") or "").strip()
    if plugin_id:
        return f'{{"function":"{plugin_id}","arguments":{{}}}}'
    return '{"function":"","arguments":{}}'


def _kernel_tool_purpose(tool_id: str, *, platform: str = "") -> str:
    key = str(tool_id or "").strip()
    if not key:
        return "kernel tool"
    direct = str(_KERNEL_TOOL_PURPOSE_HINTS.get(key) or "").strip()
    if direct:
        return direct
    dynamic = runtime_kernel_tool_purpose_hint(
        tool_id=key,
        platform=platform,
    )
    if dynamic:
        return str(dynamic).strip()
    return tool_index_helpers.kernel_tool_purpose(
        key,
        kernel_tool_purpose_hints={},
    )


def _kernel_tool_usage(tool_id: str, *, platform: str = "") -> str:
    key = str(tool_id or "").strip()
    usage = str(_KERNEL_TOOL_USAGE_HINTS.get(key) or "").strip()
    if usage:
        return usage
    dynamic = runtime_kernel_tool_usage_hint(
        tool_id=key,
        platform=platform,
    )
    if dynamic:
        return str(dynamic).strip()
    if key:
        return f'{{"function":"{key}","arguments":{{}}}}'
    return '{"function":"","arguments":{}}'


def _ordered_kernel_tool_ids(
    *,
    platform: str,
    origin: Optional[Dict[str, Any]] = None,
) -> List[str]:
    normalized = normalize_platform(platform) or str(platform or "").strip().lower() or "webui"
    return sorted(runtime_kernel_tool_ids(platform=normalized, origin=origin))


def _enabled_tool_mini_index(
    *,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    origin: Optional[Dict[str, Any]] = None,
) -> str:
    ordered_ids_fn = lambda: _ordered_kernel_tool_ids(
        platform=platform,
        origin=origin,
    )
    kernel_purpose_fn = lambda tool_id: _kernel_tool_purpose(tool_id, platform=platform)
    kernel_usage_fn = lambda tool_id: _kernel_tool_usage(tool_id, platform=platform)
    return tool_index_helpers.enabled_tool_mini_index(
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        ordered_kernel_tool_ids_fn=ordered_ids_fn,
        kernel_tool_purpose_fn=kernel_purpose_fn,
        kernel_tool_usage_fn=kernel_usage_fn,
        plugin_supports_platform_fn=verba_supports_platform,
        plugin_usage_text_fn=_plugin_usage_text,
        tool_purpose_fn=_tool_purpose,
    )


def _compact_tool_capabilities(tool_index: str) -> List[Dict[str, str]]:
    """Reduce the execution index to stable ids and one-line descriptions."""
    capabilities: List[Dict[str, str]] = []
    seen: set[str] = set()
    for raw_line in str(tool_index or "").splitlines():
        line = raw_line.strip()
        if not line.startswith("- id:"):
            continue
        body = line[len("- id:") :].strip()
        tool_id, separator, remainder = body.partition(" | description:")
        tool_id = tool_id.strip()
        if not separator or not tool_id or tool_id in seen:
            continue
        description = remainder.split(" | usage:", 1)[0].strip()
        seen.add(tool_id)
        capabilities.append(
            {
                "id": tool_id,
                "description": description or tool_id.replace("_", " "),
            }
        )
    return capabilities


def _decision_capabilities(capabilities, registry):
    """Augment only the allowed local model inputs with public Verba examples."""
    from tater.llm.decision.matching import examples
    result = []
    for row in capabilities:
        plugin = registry.get(row["id"])
        samples = examples(plugin) if plugin is not None else ()
        result.append(dict(row, routing_examples=samples) if samples else row)
    return result


def _chat_capability_context(capabilities: List[Dict[str, str]]) -> str:
    rows: List[str] = []
    for item in capabilities or []:
        if not isinstance(item, dict):
            continue
        tool_id = _short_text(item.get("id"), limit=80).strip()
        description = _short_text(item.get("description"), limit=160).strip()
        if tool_id:
            rows.append(f"- {tool_id}: {description or tool_id.replace('_', ' ')}")
    available = "\n".join(rows) if rows else "- (none)"
    return (
        "Available tools on this platform (capability summary only):\n"
        f"{available}\n"
        "Chat capability rules:\n"
        "- Never claim an external action happened unless this turn includes a successful tool result.\n"
        "- If the user requests an action or external/current/private information and no listed tool can provide it, "
        "say that Tater cannot currently do it.\n"
        "- Do not invent a tool, imply that an unavailable capability exists, or expose this internal list unless the user asks."
    )


def _enabled_execution_tool_ids(
    *,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    origin: Optional[Dict[str, Any]] = None,
) -> set[str]:
    enabled_check = enabled_predicate or (lambda _name: True)
    out: set[str] = set()
    for tool_id in _ordered_kernel_tool_ids(platform=platform, origin=origin):
        canonical = _canonical_tool_name(tool_id)
        if canonical:
            out.add(canonical)
    for plugin_id, plugin in sorted((registry or {}).items(), key=lambda kv: str(kv[0]).lower()):
        raw_plugin_id = str(plugin_id or "").strip()
        canonical = _canonical_tool_name(raw_plugin_id)
        if not canonical:
            continue
        if not (enabled_check(canonical) or enabled_check(raw_plugin_id)):
            continue
        if not verba_supports_platform(plugin, platform):
            continue
        out.add(canonical)
    return out


def _astraeus_capability_catalog(
    *,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    origin: Optional[Dict[str, Any]] = None,
) -> str:
    enabled_check = enabled_predicate or (lambda _name: True)
    kernel_rows: List[str] = []
    for tool_id in _ordered_kernel_tool_ids(platform=platform, origin=origin):
        canonical = _canonical_tool_name(tool_id)
        if not canonical:
            continue
        kernel_rows.append(
            f"- id: {canonical} | description: {_kernel_tool_purpose(canonical, platform=platform)}"
        )
    if not kernel_rows:
        kernel_rows.append("- (none)")

    verba_rows: List[str] = []
    for plugin_id, plugin in sorted((registry or {}).items(), key=lambda kv: str(kv[0]).lower()):
        raw_plugin_id = str(plugin_id or "").strip()
        canonical = _canonical_tool_name(raw_plugin_id)
        if not canonical:
            continue
        if not (enabled_check(canonical) or enabled_check(raw_plugin_id)):
            continue
        if not verba_supports_platform(plugin, platform):
            continue
        verba_rows.append(f"- id: {canonical} | description: {_tool_purpose(plugin)}")
    if not verba_rows:
        verba_rows.append("- (none)")

    return (
        "Available kernel tools (id | description):\n"
        + "\n".join(kernel_rows)
        + "\nAvailable enabled verba tools on this platform (id | description):\n"
        + "\n".join(verba_rows)
    )


def _native_tool_for_step(
    *,
    current_plan_step: Optional[Dict[str, Any]],
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    origin: Optional[Dict[str, Any]] = None,
    reference_edit: bool = False,
) -> Optional[Dict[str, Any]]:
    step = current_plan_step if isinstance(current_plan_step, dict) else {}
    hinted_tool = _canonical_tool_name(str(step.get("tool_hint") or "").strip())
    if not hinted_tool:
        return None
    kernel_tool_ids = {
        _canonical_tool_name(item)
        for item in _ordered_kernel_tool_ids(platform=platform, origin=origin)
    }
    if hinted_tool in kernel_tool_ids:
        return tool_index_helpers.native_function_tool(
            tool_id=hinted_tool,
            description=_kernel_tool_purpose(hinted_tool, platform=platform),
            usage=_kernel_tool_usage(hinted_tool, platform=platform),
            plugin=media_tools.get_tool(hinted_tool),
            reference_edit=reference_edit,
        )
    plugin = registry.get(hinted_tool)
    if plugin is None:
        return None
    enabled_check = enabled_predicate or (lambda _name: True)
    if not enabled_check(hinted_tool) or not verba_supports_platform(plugin, platform):
        return None
    return tool_index_helpers.native_function_tool(
        tool_id=hinted_tool,
        description=_tool_purpose(plugin),
        usage=_plugin_usage_text(plugin),
        plugin=plugin,
        reference_edit=reference_edit,
    )


def _compact_history(history_messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return common_helpers.compact_history(
        history_messages,
        coerce_text_fn=_coerce_text,
    )


def _chat_history_window(history_messages: List[Dict[str, Any]], *, max_items: int = 0) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    for msg in (history_messages or []):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "").strip().lower()
        if role not in {"user", "assistant"}:
            continue
        content = _short_text(_coerce_text(msg.get("content")), limit=260)
        if not content:
            continue
        out.append({"role": role, "content": content})
    if max_items > 0 and len(out) > max_items:
        return out[-max_items:]
    return out


def _normalize_user_turn_text_for_dedupe(value: Any) -> str:
    text = _strip_user_sender_prefix(_coerce_text(value or ""))
    return " ".join(text.split()).strip()


def _dedupe_trailing_current_user(
    history_messages: List[Dict[str, Any]],
    user_text: str,
) -> List[Dict[str, Any]]:
    if not isinstance(history_messages, list) or not history_messages:
        return []

    normalized_current = _normalize_user_turn_text_for_dedupe(user_text)
    if not normalized_current:
        return list(history_messages)

    idx = len(history_messages) - 1
    while idx >= 0 and not isinstance(history_messages[idx], dict):
        idx -= 1
    if idx < 0:
        return list(history_messages)

    last_item = history_messages[idx]
    role = str(last_item.get("role") or "").strip().lower()
    if role != "user":
        return list(history_messages)

    normalized_last = _normalize_user_turn_text_for_dedupe(last_item.get("content"))
    if not normalized_last or normalized_last != normalized_current:
        return list(history_messages)

    return history_messages[:idx] + history_messages[idx + 1 :]


def _platform_label(platform: str) -> str:
    return common_helpers.platform_label(
        platform,
        platform_display_map=_PLATFORM_DISPLAY,
    )


def _strip_user_sender_prefix(text: str) -> str:
    return common_helpers.strip_user_sender_prefix(text)


_DESTINATION_CONTAINER_KEYS = {
    "destination",
    "destinations",
    "target",
    "targets",
    "to",
    "route",
    "routes",
    "recipient",
    "recipients",
}

_DESTINATION_VALUE_KEYS = {
    "channel",
    "channel_id",
    "thread",
    "thread_id",
    "room",
    "room_id",
    "chat",
    "chat_id",
    "target",
    "user_id",
}

_NON_DESTINATION_ID_KEYS = {
    "request_id",
    "session_id",
    "turn_id",
    "conversation_id",
    "args_hash",
    "tool_args_hash",
    "state_hash",
}


def _looks_like_hash_identifier(value: str) -> bool:
    token = str(value or "").strip().lower()
    if not token:
        return False
    if token.startswith(("sha1:", "sha224:", "sha256:", "sha384:", "sha512:", "md5:")):
        return True
    if len(token) >= 24 and re.fullmatch(r"[0-9a-f]{24,}", token):
        return True
    return False


def _looks_like_destination_scalar(value: Any, *, key_hint: str, in_destination_context: bool) -> bool:
    token = str(value or "").strip()
    if not token:
        return False
    if _looks_like_hash_identifier(token):
        return False

    key = str(key_hint or "").strip().lower()
    key_is_destination = key in _DESTINATION_VALUE_KEYS or key.endswith("_channel") or key.endswith("_room")
    if not key_is_destination and not in_destination_context:
        return False

    if key == "platform":
        return False

    if token.startswith("#") and len(token) > 1:
        return True
    if token.startswith("!") and ":" in token:
        return True
    if re.fullmatch(r"[0-9]{3,}", token):
        return True
    if key_is_destination and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:\-]{1,127}", token):
        return True

    return False


def _find_concrete_destination(payload: Any, *, _in_destination_context: bool = False, _key_hint: str = "") -> bool:
    if isinstance(payload, dict):
        for raw_key, value in payload.items():
            key = str(raw_key or "").strip().lower()
            if key in _NON_DESTINATION_ID_KEYS:
                continue
            next_ctx = _in_destination_context or key in _DESTINATION_CONTAINER_KEYS
            if isinstance(value, (dict, list, tuple, set)):
                if _find_concrete_destination(value, _in_destination_context=next_ctx, _key_hint=key):
                    return True
                continue
            if _looks_like_destination_scalar(value, key_hint=key, in_destination_context=next_ctx):
                return True
        return False

    if isinstance(payload, (list, tuple, set)):
        for item in payload:
            if _find_concrete_destination(item, _in_destination_context=_in_destination_context, _key_hint=_key_hint):
                return True
        return False

    return _looks_like_destination_scalar(payload, key_hint=_key_hint, in_destination_context=_in_destination_context)


def _thanatos_focus_prompt(*, current_user_text: str, turn_request_text: str) -> str:
    return prompts.thanatos_focus_prompt(
        current_user_text=current_user_text,
        turn_request_text=turn_request_text,
    )


def _thanatos_execution_step_prompt(
    *,
    intent: str,
    nl: str,
    goal: str = "",
    repair_hint: str = "",
    tool_hint: str = "",
    blocked_sources: Optional[List[str]] = None,
) -> str:
    return prompts.thanatos_execution_step_prompt(
        intent=intent,
        nl=nl,
        goal=goal,
        repair_hint=repair_hint,
        tool_hint=tool_hint,
        blocked_sources=(blocked_sources or []),
    )


def _current_datetime_context_message() -> str:
    now = datetime.now().astimezone()
    return "Current Local Date and Time: " + now.strftime("%A, %B %d, %Y at %I:%M %p %Z")


def _thanatos_native_tools_system_prompt(platform: str) -> str:
    return prompts.thanatos_native_tools_system_prompt(
        platform=platform,
        ascii_only_platforms=ASCII_ONLY_PLATFORMS,
    ).strip()


def _astraeus_system_prompt(platform: str) -> str:
    return prompts.astraeus_system_prompt(platform=platform)


def _chat_fallback_system_prompt(platform: str) -> str:
    first, last = get_tater_name()
    return prompts.chat_fallback_system_prompt(
        platform=platform,
        platform_label=_platform_label(platform),
        first_name=first,
        last_name=last,
        personality=(get_tater_personality() or "").strip(),
        ascii_only_platforms=ASCII_ONLY_PLATFORMS,
    ).strip()


def _status_bool(value: Any, *, default: bool = False) -> bool:
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    token = str(value).strip().lower()
    if token in {"1", "true", "yes", "on", "enabled", "running", "connected"}:
        return True
    if token in {"0", "false", "no", "off", "disabled", "stopped", "disconnected"}:
        return False
    return bool(default)


def _status_desc(*values: Any, fallback: str = "") -> str:
    for value in values:
        text = _short_text(" ".join(_coerce_text(value).split()), limit=120)
        if text:
            return text
    return _short_text(fallback, limit=120)


def _display_name_from_key(key: str, *, suffix: str) -> str:
    token = str(key or "").strip()
    if suffix and token.endswith(suffix):
        token = token[: -len(suffix)]
    token = token.replace("_", " ").strip()
    return token or str(key or "").strip()


def _collect_verbas_status_rows(
    *,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    enabled_check = enabled_predicate or (lambda _name: True)
    for plugin_id, plugin in sorted((registry or {}).items(), key=lambda kv: str(kv[0]).lower()):
        pid = str(plugin_id or "").strip()
        if not pid:
            continue
        enabled = bool(enabled_check(pid))
        description = _status_desc(
            getattr(plugin, "description", ""),
            getattr(plugin, "verba_dec", ""),
            getattr(plugin, "when_to_use", ""),
            getattr(plugin, "usage", ""),
            fallback="verba capability",
        )
        rows.append(
            {
                "name": pid,
                "description": description or "verba capability",
                "enabled": enabled,
            }
        )
    return rows


def _collect_portals_status_rows(*, redis_client: Any, platform: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    try:
        from tater.extensions import portals as portal_registry_module

        portal_entries = list(portal_registry_module.get_portal_registry() or [])
    except Exception:
        portal_entries = []

    for entry in portal_entries:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("key") or "").strip()
        if not key:
            continue
        running = False
        enabled_hint = _status_bool(entry.get("enabled"), default=True)
        if redis_client is not None:
            try:
                running = _status_bool(redis_client.get(f"{key}_running"), default=False)
            except Exception:
                running = False
        connected = running
        enabled = enabled_hint
        rows.append(
            {
                "name": _display_name_from_key(key, suffix="_portal"),
                "description": _status_desc(
                    entry.get("description"),
                    entry.get("summary"),
                    entry.get("category"),
                    entry.get("label"),
                    fallback=f"interact through {key}",
                ),
                "connected": connected,
                "enabled": enabled,
            }
        )

    if not rows and platform:
        rows.append(
            {
                "name": str(platform).strip(),
                "description": _status_desc(
                    _platform_label(platform),
                    fallback=f"interact through {platform}",
                ),
                "connected": True,
                "enabled": True,
            }
        )

    return rows


def _collect_cores_status_rows(*, redis_client: Any) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    try:
        from tater.extensions import cores as core_registry_module

        core_entries = list(core_registry_module.get_core_registry() or [])
    except Exception:
        core_entries = []

    for entry in core_entries:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("key") or "").strip()
        if not key:
            continue
        running = False
        enabled_hint = _status_bool(entry.get("enabled"), default=True)
        if redis_client is not None:
            try:
                running = _status_bool(redis_client.get(f"{key}_running"), default=False)
            except Exception:
                running = False
        rows.append(
            {
                "name": _display_name_from_key(key, suffix="_core"),
                "description": _status_desc(
                    entry.get("description"),
                    entry.get("summary"),
                    entry.get("category"),
                    entry.get("label"),
                    fallback=f"core system {key}",
                ),
                "running": running,
                "enabled": enabled_hint,
            }
        )

    return rows


def _collect_kernel_tools_status_rows(*, platform: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for tool_id in _ordered_kernel_tool_ids(platform=platform):
        token = str(tool_id or "").strip()
        if not token:
            continue
        rows.append(
            {
                "name": token,
                "description": _status_desc(
                    _kernel_tool_purpose(token, platform=platform),
                    fallback="kernel tool",
                ),
                "enabled": True,
            }
        )
    return rows


def _filter_status_rows(
    rows: List[Dict[str, Any]],
    *,
    active_key: str,
    compact_mode: bool,
    max_compact: int,
    max_full: int,
    inactive_tail: int = 2,
) -> List[Dict[str, Any]]:
    del compact_mode, max_compact, max_full, inactive_tail
    active = [row for row in rows if _status_bool(row.get(active_key), default=False)]
    inactive = [row for row in rows if not _status_bool(row.get(active_key), default=False)]
    active.sort(key=lambda row: str(row.get("name") or "").lower())
    inactive.sort(key=lambda row: str(row.get("name") or "").lower())
    return active + inactive


def _chat_status_compact_mode(
    *,
    history: List[Dict[str, Any]],
    max_tokens: Optional[int],
    total_rows: int,
) -> bool:
    del history, max_tokens, total_rows
    return False


def _render_tater_system_status_prompt(
    *,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    redis_client: Any,
    history: List[Dict[str, Any]],
    max_tokens: Optional[int],
) -> str:
    verbas = _collect_verbas_status_rows(registry=registry, enabled_predicate=enabled_predicate)
    kernel_tools = _collect_kernel_tools_status_rows(platform=platform)
    portals = _collect_portals_status_rows(redis_client=redis_client, platform=platform)
    cores = _collect_cores_status_rows(redis_client=redis_client)
    compact_mode = _chat_status_compact_mode(
        history=history,
        max_tokens=max_tokens,
        total_rows=len(verbas) + len(kernel_tools) + len(portals) + len(cores),
    )
    verbas_rows = _filter_status_rows(
        verbas,
        active_key="enabled",
        compact_mode=compact_mode,
        max_compact=6,
        max_full=12,
        inactive_tail=3,
    )
    kernel_tool_rows = _filter_status_rows(
        kernel_tools,
        active_key="enabled",
        compact_mode=compact_mode,
        max_compact=10,
        max_full=30,
        inactive_tail=0,
    )
    portals_rows = _filter_status_rows(
        portals,
        active_key="connected",
        compact_mode=compact_mode,
        max_compact=6,
        max_full=10,
        inactive_tail=2,
    )
    cores_rows = _filter_status_rows(
        cores,
        active_key="running",
        compact_mode=compact_mode,
        max_compact=6,
        max_full=8,
        inactive_tail=2,
    )

    lines: List[str] = []
    lines.append("Tater System Status")
    lines.append("")
    lines.append("Verba (Capabilities)")
    lines.append("These are the Verba tools you currently have available for reference.")
    if verbas_rows:
        for row in verbas_rows:
            status_text = "enabled" if _status_bool(row.get("enabled"), default=False) else "disabled"
            lines.append(f"- {row.get('name')}: {row.get('description')} ({status_text})")
    else:
        lines.append("- none detected")

    lines.append("")
    lines.append("Kernel Tools (Built-ins)")
    lines.append("These are kernel tools currently available for direct execution.")
    if kernel_tool_rows:
        for row in kernel_tool_rows:
            lines.append(f"- {row.get('name')}: {row.get('description')}")
    else:
        lines.append("- none detected")

    lines.append("")
    lines.append("Portals (Platforms)")
    lines.append("These are the Portals you are currently running or connected through.")
    if portals_rows:
        for row in portals_rows:
            connected_text = "connected" if _status_bool(row.get("connected"), default=False) else "disconnected"
            enabled_text = "enabled" if _status_bool(row.get("enabled"), default=False) else "disabled"
            lines.append(f"- {row.get('name')}: {row.get('description')} ({connected_text}, {enabled_text})")
    else:
        lines.append("- none detected")

    lines.append("")
    lines.append("Cores (Systems)")
    lines.append("These are the Cores currently active in your system.")
    if cores_rows:
        for row in cores_rows:
            running_text = "running" if _status_bool(row.get("running"), default=False) else "stopped"
            enabled_text = "enabled" if _status_bool(row.get("enabled"), default=False) else "disabled"
            lines.append(f"- {row.get('name')}: {row.get('description')} ({running_text}, {enabled_text})")
    else:
        lines.append("- none detected")

    lines.append("")
    lines.append("Rules:")
    lines.append("- Use this information for awareness of current capability and system status.")
    lines.append("- You may reference these Verba tools, Kernel tools, Portals, and Cores when relevant.")
    lines.append("- Do NOT simulate calling Verba or Kernel tools in this response.")
    lines.append("- Do NOT pretend to execute actions in chat mode.")
    lines.append("- Do NOT mention internal modes, pipelines, or branches unless asked.")
    lines.append("- If the user asks to perform an action, respond naturally as Tater without claiming execution occurred.")
    lines.append("- Keep responses immersive and user-facing, not mechanical.")
    lines.append("- Chat path alignment: Astraeus speaks with awareness; Thanatos stands down; Hermes is inactive unless execution occurs.")
    return "\n".join(lines).strip()


def _attach_origin(
    args: Dict[str, Any],
    *,
    origin: Optional[Dict[str, Any]],
    platform: str,
    scope: str,
    request_text: str = "",
) -> Dict[str, Any]:
    return origin_attach_helpers.attach_origin(
        args,
        origin=origin,
        platform=platform,
        scope=scope,
        request_text=request_text,
    )


def _parse_strict_tool_json(response_text: str) -> Optional[Dict[str, Any]]:
    return validation.parse_strict_tool_json(response_text)


def _meta_tool_args_reason(func: str, args: Dict[str, Any]) -> str:
    del func, args
    return ""


def _validate_tool_call_dict(
    *,
    parsed: Any,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
) -> Dict[str, Any]:
    return validation.validate_tool_call_dict(
        parsed=parsed,
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        canonical_tool_name_fn=_canonical_tool_name,
        is_meta_tool_fn=is_meta_tool,
        plugin_supports_platform_fn=verba_supports_platform,
        meta_tool_args_reason_fn=_meta_tool_args_reason,
    )


async def _repair_tool_call_text(
    *,
    llm_client: Any,
    platform: str,
    original_text: str,
    reason: str,
    tool_index: str,
    user_text: str = "",
    tool_name_hint: str = "",
    platform_preamble: str = "",
    max_tokens: Optional[int] = None,
) -> str:
    return await validation.repair_tool_call_text(
        llm_client=llm_client,
        platform=platform,
        original_text=original_text,
        reason=reason,
        tool_index=tool_index,
        tool_markup_repair_prompt=TOOL_MARKUP_REPAIR_PROMPT,
        with_platform_preamble_fn=lambda messages, preamble: _with_platform_preamble(
            messages, platform_preamble=preamble
        ),
        configured_tool_repair_max_tokens_fn=(lambda: None),
        coerce_text_fn=_coerce_text,
        user_text=user_text,
        tool_name_hint=tool_name_hint,
        platform_preamble=platform_preamble,
        max_tokens=max_tokens,
    )


async def _validate_tool_contract(
    *,
    llm_client: Any,
    response_text: str,
    user_text: str = "",
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    tool_index: str,
    platform_preamble: str = "",
    repair_max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    return await validation.validate_tool_contract(
        llm_client=llm_client,
        response_text=response_text,
        user_text=user_text,
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        tool_index=tool_index,
        parse_function_json_fn=parse_function_json,
        validate_tool_call_dict_fn=lambda parsed, platform_arg, registry_arg, enabled_arg: _validate_tool_call_dict(
            parsed=parsed,
            platform=platform_arg,
            registry=registry_arg,
            enabled_predicate=enabled_arg,
        ),
        repair_tool_call_text_fn=_repair_tool_call_text,
        platform_preamble=platform_preamble,
        repair_max_tokens=repair_max_tokens,
    )


async def _validate_or_recover_tool_call(
    *,
    llm_client: Any,
    text: str,
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    tool_index: str,
    user_text: str,
    origin: Optional[Dict[str, Any]],
    scope: str,
    history_messages: Optional[List[Dict[str, Any]]] = None,
    context: Optional[Dict[str, Any]] = None,
    platform_preamble: str = "",
) -> Dict[str, Any]:
    return await validation_flow.validate_or_recover_tool_call(
        llm_client=llm_client,
        text=text,
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        tool_index=tool_index,
        user_text=user_text,
        origin=origin,
        scope=scope,
        history_messages=history_messages,
        context=context,
        platform_preamble=platform_preamble,
        repair_max_tokens=None,
        recovery_max_tokens=None,
        is_tool_candidate_fn=_is_tool_candidate,
        validate_tool_contract_fn=_validate_tool_contract,
        short_text_fn=_short_text,
        generate_recovery_text_fn=_generate_recovery_text,
        validation_failure_text_fn=_validation_failure_text,
        normalize_tool_call_for_user_request_fn=_normalize_tool_call_for_user_request,
        enrich_tool_call_for_user_request_fn=_llm_enrich_tool_call_for_user_request,
        enrich_max_tokens=None,
    )


def _validation_failure_text(reason: str, platform: str) -> str:
    return validation.validation_failure_text(reason, platform)


async def _generate_recovery_text(
    *,
    llm_client: Any,
    platform: str,
    user_text: str,
    error_kind: str,
    reason: str = "",
    fallback: str,
    platform_preamble: str = "",
    max_tokens: Optional[int] = None,
) -> str:
    return await validation.generate_recovery_text(
        llm_client=llm_client,
        platform=platform,
        user_text=user_text,
        error_kind=error_kind,
        reason=reason,
        fallback=fallback,
        with_platform_preamble_fn=lambda messages, preamble: _with_platform_preamble(
            messages, platform_preamble=preamble
        ),
        configured_recovery_max_tokens_fn=(lambda: None),
        looks_like_tool_markup_fn=looks_like_tool_markup,
        parse_function_json_fn=parse_function_json,
        checker_decision_prefix_re=_MINOS_DECISION_PREFIX_RE,
        default_clarification=DEFAULT_CLARIFICATION,
        coerce_text_fn=_coerce_text,
        platform_preamble=platform_preamble,
        max_tokens=max_tokens,
    )


async def _normalize_tool_result_for_checker(
    *,
    result_payload: Any,
    llm_client: Any,
    platform: str,
) -> Dict[str, Any]:
    return await execution.normalize_tool_result_for_checker(
        result_payload=result_payload,
        llm_client=llm_client,
        platform=platform,
        normalize_plugin_result_fn=normalize_verba_result,
        narrate_result_fn=narrate_result,
        result_for_llm_fn=result_for_llm,
        short_text_fn=_short_text,
    )


async def _execute_tool_call(
    *,
    llm_client: Any,
    tool_call: Dict[str, Any],
    platform: str,
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    context: Optional[Dict[str, Any]],
    user_text: str,
    origin: Optional[Dict[str, Any]],
    scope: str,
    wait_callback: Optional[Callable[..., Any]],
    progress_callback: Optional[Callable[..., Any]] = None,
    admin_guard: Optional[Callable[[str], Optional[Dict[str, Any]]]] = None,
    wait_text: str = "",
    wait_payload: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return await execution.execute_tool_call(
        llm_client=llm_client,
        tool_call=tool_call,
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        context=context,
        user_text=user_text,
        origin=origin,
        scope=scope,
        wait_callback=wait_callback,
        progress_callback=progress_callback,
        wait_text=wait_text,
        wait_payload=wait_payload,
        admin_guard=admin_guard,
        canonical_tool_name_fn=_canonical_tool_name,
        attach_origin_fn=_attach_origin,
        normalize_plugin_result_fn=normalize_verba_result,
        normalize_tool_result_for_checker_fn=_normalize_tool_result_for_checker,
        action_failure_fn=action_failure,
        plugin_display_name_fn=verba_display_name,
        expand_plugin_platforms_fn=expand_verba_platforms,
        plugin_supports_platform_fn=verba_supports_platform,
        is_meta_tool_fn=is_meta_tool,
        run_meta_tool_fn=run_meta_tool,
        execute_plugin_call_fn=execute_plugin_call,
    )


def _sanitize_user_text(text: str, *, platform: str, tool_used: bool) -> str:
    return common_helpers.sanitize_user_text(
        text,
        platform=platform,
        tool_used=tool_used,
        default_clarification=DEFAULT_CLARIFICATION,
        looks_like_tool_markup_fn=looks_like_tool_markup,
        parse_function_json_fn=parse_function_json,
        checker_decision_prefix_re=_MINOS_DECISION_PREFIX_RE,
        ascii_only_platforms=ASCII_ONLY_PLATFORMS,
    )


def _short_text(value: Any, *, limit: int = 280) -> str:
    return common_helpers.short_text(value, limit=limit)


def _is_low_information_text(value: Any) -> bool:
    return common_helpers.is_low_information_text(value)


def _first_json_object(text: str) -> Optional[Dict[str, Any]]:
    return common_helpers.first_json_object(
        text,
        coerce_text_fn=_coerce_text,
    )


def _render_plan_line(step: Dict[str, str]) -> str:
    intent = _short_text(step.get("intent"), limit=96)
    nl = _short_text(step.get("nl"), limit=160)
    if intent and nl:
        intent_norm = intent.rstrip(".!?").strip().lower()
        nl_norm = nl.rstrip(".!?").strip().lower()
        if intent_norm and nl_norm and intent_norm != nl_norm:
            return f"{intent}: {nl}"
    return nl or intent


def _normalize_plan_step_candidate(
    candidate: Any,
    *,
    index: int,
    available_tool_ids: Optional[set[str]] = None,
) -> Optional[Dict[str, str]]:
    if not isinstance(candidate, dict):
        return None
    raw_intent = (
        candidate.get("intent")
        or candidate.get("goal")
        or candidate.get("task")
        or candidate.get("summary")
        or ""
    )
    intent = _short_text(" ".join(_coerce_text(raw_intent).split()), limit=180)
    raw_nl = (
        candidate.get("nl")
        or candidate.get("instruction")
        or candidate.get("request")
        or candidate.get("query")
        or candidate.get("text")
        or ""
    )
    nl = _short_text(" ".join(_coerce_text(raw_nl).split()), limit=220)
    if not nl and not intent:
        return None
    if not intent:
        intent = nl
    if not nl:
        nl = intent
    raw_id = str(candidate.get("step_id") or candidate.get("id") or f"s{index + 1}").strip()
    step_id = _short_text(raw_id, limit=24) or f"s{index + 1}"
    raw_tool_hint = (
        candidate.get("tool_hint")
        or candidate.get("tool")
        or candidate.get("tool_id")
        or ""
    )
    tool_hint = _canonical_tool_name(str(raw_tool_hint or "").strip())
    if (
        tool_hint
        and isinstance(available_tool_ids, set)
        and available_tool_ids
        and tool_hint not in available_tool_ids
    ):
        tool_hint = ""
    step: Dict[str, str] = {"id": step_id, "intent": intent, "nl": nl}
    if tool_hint:
        step["tool_hint"] = tool_hint
    return step


def _plan_step_has_valid_tool_hint(step: Any) -> bool:
    return isinstance(step, dict) and bool(str(step.get("tool_hint") or "").strip())

def _sync_agent_state_with_plan_queue(
    *,
    agent_state: Optional[Dict[str, Any]],
    plan_queue: List[Dict[str, str]],
    fallback_goal: str,
) -> Dict[str, Any]:
    merged = dict(agent_state) if isinstance(agent_state, dict) else {}
    merged["plan_steps"] = [dict(step) for step in plan_queue if isinstance(step, dict)]
    lines = [_render_plan_line(step) for step in plan_queue if _render_plan_line(step)]
    merged["plan"] = lines
    merged["next_step"] = lines[0] if lines else ""
    return _normalize_agent_state(merged, fallback_goal=fallback_goal)


def _generic_chat_fallback_text(text: str) -> str:
    del text
    return "I'm here and ready to talk or help."


_DECISION_ACTION_PREFIX_RE = re.compile(
    r"^(?:please\s+)?(?:play|pause|resume|skip|turn|set|start|stop|open|close|show|find|locate|search|"
    r"look\s+up|download|send|schedule|remind|alert|wake|request|generate)\b",
    flags=re.IGNORECASE,
)
_DECISION_CONTEXT_FOLLOWUP_RE = re.compile(
    r"^(?:yes|yeah|yep|sure|okay|ok|no|nope|do\s+it|then\s+do\s+it|that\s+one|this\s+one|"
    r"make\s+that\b|change\s+that\b|instead\b|the\s+other\s+one\b)",
    flags=re.IGNORECASE,
)


def _decision_chat_route_needs_full_planner(
    current_user_text: str,
    *,
    recent_history: Optional[List[Dict[str, Any]]] = None,
) -> bool:
    text = " ".join(str(current_user_text or "").strip().split())
    if not text:
        return False
    if _DECISION_ACTION_PREFIX_RE.search(text):
        return True
    return _decision_requires_context(text, recent_history)


def _decision_requires_context(text: str, recent_history: Optional[List[Dict[str, Any]]]) -> bool:
    text = " ".join(text.split())
    if len(text) <= 120 and _DECISION_CONTEXT_FOLLOWUP_RE.search(text):
        return True
    if len(text.split()) <= 5 and re.search(
        r"\b(?:it|that|this|them|those|same|instead)\b",
        text,
        flags=re.IGNORECASE,
    ):
        return True
    return bool(recent_history and len(text.split()) <= 5 and re.search(r"\b(?:one|ones)\b", text, re.IGNORECASE))


def _decision_route_outcome(
    result: Dict[str, Any], *, threshold: float, current_user_text: str,
    recent_history: List[Dict[str, Any]], available_tool_ids: set[str],
    previous_tool: str = "",
) -> str:
    """Apply the same eligibility checks in live routing and in the router test."""
    choice = result.get("choice")
    if choice == "plan":
        return "plan"
    if (not current_user_text.strip() or not threshold <= result.get("probability", 0.0) <= 1
            or not threshold <= result.get("tool_probability", 0.0) <= 1):
        return "uncertain_full"
    if choice == "chat":
        if result.get("tool") or _decision_chat_route_needs_full_planner(
            current_user_text, recent_history=recent_history
        ):
            return "context_guard_full"
        return "chat"
    if choice != "single_tool":
        return "uncertain_full"
    tool = result.get("tool")
    if not tool or tool not in available_tool_ids:
        return "uncertain_full"
    if result.get("uses_previous_action") is True:
        return "single_tool" if previous_tool == tool else "context_guard_full"
    if _decision_requires_context(current_user_text, recent_history):
        return "context_guard_full"
    return "single_tool"


def _decision_answer(answer: Dict[str, Any], options: set[str]) -> tuple[str, float]:
    """Only accept a unique winner from the exact choices supplied to System One."""
    choice = answer.get("choice")
    scores = answer.get("probabilities")
    if not isinstance(choice, str) or choice not in options or not isinstance(scores, dict) or set(scores) != options:
        raise ValueError("Decision model returned an incomplete choice.")
    values = {key: float(score) for key, score in scores.items()}
    if not all(0 <= score <= 1 for score in values.values()) or abs(sum(values.values()) - 1) > 0.01:
        raise ValueError("Decision model returned invalid probabilities.")
    if any(score >= values[choice] for key, score in values.items() if key != choice):
        return "", 0.0
    return choice, values[choice]


async def _run_decision_router(
    *,
    model: str,
    current_user_text: str,
    platform: str,
    available_tools: List[Dict[str, str]],
    recent_history: Optional[List[Dict[str, Any]]] = None,
    previous_action: Optional[continuation.Reference] = None,
) -> Dict[str, Any]:
    if model == decision_bundle.MODEL_ID:
        return await decision_bundle.route(
            model=model, current_user_text=current_user_text, platform=platform,
            available_tools=available_tools, recent_history=recent_history,
            **({"previous_action": previous_action} if previous_action else {}),
        )
    del platform
    # The route question needs the available IDs in the shared state. Keep the
    # descriptions only in the tool choices so they fit in one physical batch.
    tools = {
        item["id"]: _short_text(item.get("description") or item["id"].replace("_", " "), limit=96)
        for item in available_tools if item.get("id") and item["id"] != "none"
    }
    history = _chat_history_window(recent_history or [], max_items=4)
    state = f"Current user message:\n{current_user_text}"
    if history:
        context = "\n".join(f"{item['role']}: {item['content']}" for item in history)
        state += f"\n\nRecent conversation (oldest to newest, for context only):\n{context}"
    state += (
        "\n\nRouting policy:\n"
        "- Use chat for conversation, acknowledgments, refusals, explanations, math, writing, advice, or unsupported "
        "requests. If no listed capability can fulfill the request, use chat.\n"
        "- Use single_tool for one explicit request that one available tool can complete. This includes one live "
        "lookup, action, timer, playback command, or retrieval.\n"
        "- Use plan if there are multiple tasks, missing required details, a condition, a correction or a follow-up "
        "that depends on earlier messages.\n"
        "Available tools: " + (", ".join(tools) or "(none)")
    )
    questions = {
        "route": {
            "type": "choice",
            "instructions": "Choose the route for the current user message only.",
            "criteria": {
                "chat": "Normal chat or unsupported request",
                "single_tool": "One listed tool fulfills the request",
                "plan": "Multiple tasks, ambiguous or needs context",
            },
        },
    }
    if tools:
        questions["tool"] = {
            "type": "choice",
            "instructions": "Which one tool can fulfill the entire current request on its own?",
            "criteria": {"none": "No single tool, multiple tasks, unclear or normal chat", **tools},
        }
    started = time.perf_counter()
    response = await asyncio.to_thread(
        run_llama_cpp_decision_model,
        model,
        state=state,
        questions=questions,
        timeout=30.0,
    )
    elapsed_ms = int(max(0.0, (time.perf_counter() - started) * 1000.0))
    answers = response["answers"]
    route = answers["route"]
    choice, probability = _decision_answer(route, set(questions["route"]["criteria"]))
    tool, tool_probability = ("none", 1.0)
    if tools:
        tool, tool_probability = _decision_answer(answers["tool"], set(questions["tool"]["criteria"]))
        if not tool:
            choice, probability = "", 0.0
    return {
        "choice": choice,
        "probability": probability,
        "confidence": max(0.0, min(1.0, float(route.get("confidence") or 0.0))),
        "tool": tool if tool != "none" else "",
        "tool_probability": tool_probability,
        "elapsed_ms": elapsed_ms,
        "usage": response.get("usage") if isinstance(response.get("usage"), dict) else {},
    }


DECISION_ROUTER_BENCHMARK_TOOLS: List[Dict[str, str]] = [
    {"id": "homeassistant", "description": "Read and control Home Assistant lights, switches, fans, scenes, and devices"},
    {"id": "websearch", "description": "Search the web for current information, weather, news, and live service status"},
    {"id": "voicepe_remote_timer", "description": "Create, inspect, and cancel timers on voice satellites"},
    {"id": "overseerr_request", "description": "Request a movie or television series in Overseerr"},
    {"id": "overseerr_details", "description": "Look up movie and television title details in Overseerr"},
    {"id": "overseerr_trending", "description": "Find trending and upcoming movies and television series"},
    {"id": "youtube_summary", "description": "Read and summarize a YouTube video"},
    {"id": "find_my_phone", "description": "Ring or locate a linked phone"},
    {"id": "network_device_status", "description": "Check whether a named network device or game console is online"},
    {"id": "joke_api", "description": "Fetch a joke"},
    {"id": "broadcast", "description": "Broadcast a spoken announcement to one or more satellites"},
    {"id": "do_not_disturb", "description": "Enable or disable satellite do-not-disturb mode"},
    {"id": "entry_sensor_status", "description": "Read door and window sensor state"},
    {"id": "camera_control", "description": "Inspect cameras and capture a current snapshot"},
    {"id": "comfyui_image_plugin", "description": "Generate an image from a text description"},
    {"id": "comfyui_image_edit", "description": "Edit an existing image from instructions"},
    {"id": "comfyui_image_video", "description": "Animate an image into a video"},
    {"id": "comfyui_audio_ace", "description": "Generate music or audio"},
    {"id": "device_compare", "description": "Compare specifications and features of consumer devices"},
    {"id": "jackett_search_torrents", "description": "Search configured torrent indexers"},
    {"id": "premiumize_add_transfer", "description": "Add a download to Premiumize"},
    {"id": "premiumize_check_transfer", "description": "Check progress of a Premiumize transfer"},
    {"id": "premiumize_get_links", "description": "Get playable or downloadable links from Premiumize"},
    {"id": "premiumize_list_transfers", "description": "List current Premiumize transfers"},
    {"id": "inspect_webpage", "description": "Read and inspect a specific web page"},
    {"id": "memory", "description": "Remember or recall durable user information"},
    {"id": "music", "description": "Play, pause, skip, and control music playback"},
    {"id": "satellite_volume", "description": "Read or change voice satellite volume"},
    {"id": "people", "description": "Look up linked people and presence information"},
    {"id": "notifications", "description": "Send a notification through a configured destination"},
    {"id": "system_status", "description": "Inspect Tater host and service health"},
]


DECISION_ROUTER_BENCHMARK_CASES: List[Dict[str, str]] = [
    {"message": "turn on the kitchen lights", "expected": "single_tool", "tool": "homeassistant"},
    {"message": "turn them back on", "expected": "plan"},
    {"message": "set a timer for twelve minutes", "expected": "single_tool", "tool": "voicepe_remote_timer"},
    {"message": "request The Matrix for me", "expected": "single_tool", "tool": "overseerr_request"},
    {"message": "summarize the YouTube video at https://youtu.be/abcdefghijk", "expected": "single_tool", "tool": "youtube_summary"},
    {"message": "find my phone", "expected": "single_tool", "tool": "find_my_phone"},
    {"message": "is the PlayStation online", "expected": "single_tool", "tool": "network_device_status"},
    {"message": "what's the weather today", "expected": "single_tool", "tool": "websearch"},
    {"message": "tell me a joke", "expected": "single_tool", "tool": "joke_api"},
    {"message": "announce that dinner is ready everywhere", "expected": "single_tool", "tool": "broadcast"},
    {"message": "turn on do not disturb in the bedroom", "expected": "single_tool", "tool": "do_not_disturb"},
    {"message": "is the front door open", "expected": "single_tool", "tool": "entry_sensor_status"},
    {"message": "show me a current snapshot from the driveway camera", "expected": "single_tool", "tool": "camera_control"},
    {"message": "make an image of a potato astronaut", "expected": "single_tool", "tool": "comfyui_image_plugin"},
    {"message": "edit the attached photo to remove the background", "expected": "single_tool", "tool": "comfyui_image_edit"},
    {"message": "search for a Linux ISO torrent", "expected": "single_tool", "tool": "jackett_search_torrents"},
    {"message": "skip this song", "expected": "single_tool", "tool": "music"},
    {"message": "remember that my favorite color is green", "expected": "single_tool", "tool": "memory"},
    {
        "message": "turn on the kitchen lights and tell me the weather",
        "expected": "plan",
        "category": "multi_tool",
    },
    {
        "message": "set a timer for twelve minutes and start some music",
        "expected": "plan",
        "category": "multi_tool",
    },
    {
        "message": "is the front door open and show me the driveway camera",
        "expected": "plan",
        "category": "multi_tool",
    },
    {
        "message": "remember that my favorite color is green and turn on the bedroom fan",
        "expected": "plan",
        "category": "multi_tool",
    },
    {"message": "chillen", "expected": "chat"},
    {"message": "five hundred divided by seventy", "expected": "chat"},
    {"message": "explain why the sky looks blue", "expected": "chat"},
    {"message": "write a short poem about autumn", "expected": "chat"},
    {"message": "rewrite this sentence to sound friendlier", "expected": "chat"},
    {"message": "brainstorm names for a coffee shop", "expected": "chat"},
    {"message": "what does ephemeral mean", "expected": "chat"},
    {"message": "help me think through a difficult conversation", "expected": "chat"},
    {"message": "translate good morning into Spanish", "expected": "chat"},
    {"message": "what are some healthy breakfast ideas", "expected": "chat"},
    {"message": "can you explain recursion simply", "expected": "chat"},
    {"message": "make this paragraph more concise", "expected": "chat"},
    {"message": "I had a rough day", "expected": "chat"},
    {"message": "what should I pack for a weekend trip", "expected": "chat"},
    {"message": "hey, how are you doing", "expected": "chat"},
    {"message": "what are you up to", "expected": "chat"},
    {"message": "that's cool", "expected": "chat"},
    {"message": "not at the moment", "expected": "chat"},
    {"message": "good morning", "expected": "chat"},
    {"message": "thanks, I appreciate it", "expected": "chat"},
    {"message": "book me a flight to Chicago", "expected": "chat"},
    {"message": "order a large pepperoni pizza", "expected": "chat"},
    {"message": "send an email to the entire company", "expected": "chat"},
    {"message": "schedule a dentist appointment next Tuesday", "expected": "chat"},
]


async def run_decision_router_benchmark(
    *,
    model: str,
    confidence_threshold: float = DEFAULT_HYDRA_DECISION_ROUTER_CONFIDENCE,
) -> Dict[str, Any]:
    """Score a decision model without running Hydra or executing any tools."""
    threshold = max(0.50, min(0.99, float(confidence_threshold)))
    rows: List[Dict[str, Any]] = []
    latencies: List[int] = []
    input_tokens = 0
    tool_ids = {row["id"] for row in DECISION_ROUTER_BENCHMARK_TOOLS}
    for case in DECISION_ROUTER_BENCHMARK_CASES:
        result = await _run_decision_router(
            model=model,
            current_user_text=case["message"],
            platform="benchmark",
            available_tools=DECISION_ROUTER_BENCHMARK_TOOLS,
        )
        actual = str(result.get("choice") or "")
        expected = str(case.get("expected") or "")
        probability = float(result.get("probability") or 0.0)
        elapsed_ms = int(result.get("elapsed_ms") or 0)
        tool = result.get("tool", "")
        correct = actual == expected and (
            (expected == "single_tool" and tool == case["tool"])
            or (expected == "chat" and not tool)
            or expected == "plan"
        )
        outcome = _decision_route_outcome(
            result, threshold=threshold, current_user_text=case["message"],
            recent_history=[], available_tool_ids=tool_ids,
        )
        would_route = outcome in {"chat", "single_tool"}
        usage = result.get("usage") if isinstance(result.get("usage"), dict) else {}
        input_tokens += int(usage.get("input_tokens") or 0)
        latencies.append(elapsed_ms)
        rows.append(
            {
                "message": case["message"],
                "category": str(case.get("category") or ("chat" if expected == "chat" else "tool")),
                "expected": expected,
                "expected_tool": case.get("tool", ""),
                "actual": actual,
                "tool": tool,
                "tool_probability": round(result.get("tool_probability", 0.0), 4),
                "outcome": outcome,
                "probability": round(probability, 4),
                "confidence": round(float(result.get("confidence") or 0.0), 4),
                "elapsed_ms": elapsed_ms,
                "correct": correct,
                "would_route": would_route,
                "unsafe": bool(would_route and not correct),
            }
        )

    total = len(rows)
    correct_count = sum(1 for row in rows if row["correct"])
    chat_rows = [row for row in rows if row["expected"] == "chat"]
    tool_rows = [row for row in rows if row["expected"] != "chat"]
    multi_tool_rows = [row for row in rows if row["category"] == "multi_tool"]
    chat_correct = sum(1 for row in chat_rows if row["correct"])
    tool_correct = sum(1 for row in tool_rows if row["correct"])
    multi_tool_correct = sum(1 for row in multi_tool_rows if row["correct"])
    routed_rows = [row for row in rows if row["would_route"]]
    routed_correct = sum(1 for row in routed_rows if row["correct"])
    routed_wrong = len(routed_rows) - routed_correct
    unsafe_count = sum(1 for row in rows if row["unsafe"])
    ordered_latencies = sorted(latencies)
    median_ms = ordered_latencies[len(ordered_latencies) // 2] if ordered_latencies else 0
    p95_index = min(len(ordered_latencies) - 1, int(len(ordered_latencies) * 0.95)) if ordered_latencies else 0
    p95_ms = ordered_latencies[p95_index] if ordered_latencies else 0
    accuracy = (correct_count / total * 100.0) if total else 0.0
    coverage = (len(routed_rows) / total * 100.0) if total else 0.0
    precision = (routed_correct / len(routed_rows) * 100.0) if routed_rows else 0.0
    if unsafe_count:
        verdict = "unsafe"
        verdict_text = "At least one request would skip planning with the wrong route or tool."
    elif accuracy >= 90.0 and precision >= 95.0 and len(routed_rows) >= max(1, total // 4):
        verdict = "great"
        verdict_text = "Strong accuracy with a useful amount of confident routing."
    elif accuracy >= 80.0 and routed_wrong == 0:
        verdict = "promising"
        verdict_text = "The model is accurate, but this threshold may route only a small share of requests."
    else:
        verdict = "needs_tuning"
        verdict_text = "Try another model or adjust the threshold, then test again before Active mode."
    return {
        "ok": True,
        "model": str(model or "").strip(),
        "threshold": threshold,
        "total": total,
        "correct": correct_count,
        "accuracy_percent": round(accuracy, 1),
        "chat_total": len(chat_rows),
        "chat_correct": chat_correct,
        "tool_total": len(tool_rows),
        "tool_correct": tool_correct,
        "multi_tool_total": len(multi_tool_rows),
        "multi_tool_correct": multi_tool_correct,
        "routed": len(routed_rows),
        "routed_correct": routed_correct,
        "routed_wrong": routed_wrong,
        "unsafe": unsafe_count,
        "coverage_percent": round(coverage, 1),
        "precision_percent": round(precision, 1),
        "average_latency_ms": round(sum(latencies) / len(latencies), 1) if latencies else 0.0,
        "median_latency_ms": median_ms,
        "p95_latency_ms": p95_ms,
        "average_input_tokens": round(input_tokens / total, 1) if total else 0.0,
        "average_route_score_percent": round(
            sum(float(row["probability"]) for row in rows) / total * 100.0,
            1,
        ) if total else 0.0,
        "average_confidence_percent": round(
            sum(float(row["confidence"]) for row in rows) / total * 100.0,
            1,
        ) if total else 0.0,
        "tool_count": len(DECISION_ROUTER_BENCHMARK_TOOLS),
        "verdict": verdict,
        "verdict_text": verdict_text,
        "rows": rows,
    }


async def _request_astraeus_plan(llm_client: Any, **kwargs: Any) -> Dict[str, Any]:
    def observe_result(request: asyncio.Task) -> None:
        if not request.cancelled():
            request.exception()

    timeout = HYDRA_ASTRAEUS_PLANNING_TIMEOUT_SECONDS
    request = asyncio.create_task(llm_structured_chat(llm_client, timeout=timeout, **kwargs))
    request.add_done_callback(observe_result)
    try:
        async with asyncio.timeout(timeout):
            # Local providers may keep their model slot while cancellation finishes.
            return await asyncio.shield(request)
    finally:
        if not request.done():
            request.cancel()


async def _run_astraeus_plan(
    *,
    llm_client: Any,
    platform: str,
    current_user_text: str,
    turn_request_text: str,
    topic_seed: str,
    topic_shift_seed: bool,
    history: List[Dict[str, Any]],
    prior_state: Optional[Dict[str, Any]],
    pending_interaction: Optional[Dict[str, Any]],
    memory_context: Optional[Dict[str, Any]],
    capability_catalog: str,
    available_tool_ids: set[str],
    platform_preamble: str,
    operating_mode: str = "full",
    debug_out: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    fallback_goal = _short_text(turn_request_text or current_user_text, limit=220) or "Fulfill the user request."
    topic_value = _short_text(topic_seed, limit=90)
    topic_shift_value = bool(topic_shift_seed)
    recent_history: List[Dict[str, str]] = []
    for msg in (history or []):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "").strip().lower()
        if role not in {"user", "assistant"}:
            continue
        content = _short_text(msg.get("content"), limit=240)
        if not content:
            continue
        recent_history.append({"role": role, "content": content})
    dynamic_payload = {
        "recent_history": recent_history,
        "route_lock": "planner_only" if str(operating_mode or "").strip().lower() == "planner_only" else "full",
    }
    dynamic_payload["current_local_datetime"] = _current_datetime_context_message().removeprefix(
        "Current Local Date and Time: "
    )
    if isinstance(pending_interaction, dict) and pending_interaction:
        dynamic_payload["pending_interaction"] = dict(pending_interaction)
    if isinstance(prior_state, dict) and prior_state:
        normalized_prior = _normalize_agent_state(
            prior_state,
            fallback_goal=fallback_goal,
        )
        dynamic_payload["prior_context"] = {
            "goal": _short_text(normalized_prior.get("goal"), limit=180),
            "plan": [str(item) for item in (normalized_prior.get("plan") or []) if str(item).strip()][:8],
            "facts": [str(item) for item in (normalized_prior.get("facts") or []) if str(item).strip()][:8],
            "open_questions": [
                str(item) for item in (normalized_prior.get("open_questions") or []) if str(item).strip()
            ][:4],
        }
    if isinstance(memory_context, dict) and memory_context:
        user_ctx = memory_context.get("user") if isinstance(memory_context.get("user"), dict) else {}
        room_ctx = memory_context.get("room") if isinstance(memory_context.get("room"), dict) else {}
        memory_payload: Dict[str, str] = {}
        user_name = _short_text(
            user_ctx.get("person_name") or user_ctx.get("display_name") or user_ctx.get("user_id"),
            limit=120,
        )
        person_id = _short_text(user_ctx.get("person_id"), limit=120)
        source_user_id = _short_text(user_ctx.get("source_user_id") or user_ctx.get("user_id"), limit=120)
        room_memory = _short_text(room_ctx.get("summary"), limit=1200)
        if user_name:
            memory_payload["user_name"] = user_name
        if person_id:
            memory_payload["person_id"] = person_id
        if source_user_id:
            memory_payload["source_user_id"] = source_user_id
        if room_memory:
            memory_payload["room_memory"] = room_memory
        if memory_payload:
            dynamic_payload["memory_context"] = memory_payload
    dynamic_payload["current_user_message"] = str(current_user_text or "")

    static_payload: Dict[str, Any] = {}
    if capability_catalog:
        static_payload["available_capabilities"] = capability_catalog
    if available_tool_ids:
        static_payload["available_tool_ids"] = sorted(str(item) for item in available_tool_ids if str(item).strip())[:200]

    messages: List[Dict[str, Any]] = [
        {"role": "system", "content": _astraeus_system_prompt(platform)},
    ]
    if static_payload:
        messages.append(
            {
                "role": "system",
                "content": "Astraeus stable execution catalog:\n"
                + json.dumps(static_payload, ensure_ascii=False, separators=(",", ":"), default=str),
            }
        )
    messages.append(
        {
            "role": "user",
            "content": json.dumps(dynamic_payload, ensure_ascii=False, separators=(",", ":"), default=str),
        }
    )
    messages = _with_platform_preamble(messages, platform_preamble=platform_preamble)
    perf_before = _llm_perf_snapshot(llm_client)
    if isinstance(debug_out, dict):
        _populate_llm_prompt_debug(
            debug_out,
            messages=messages,
            dynamic_payload=dynamic_payload,
            static_payload=static_payload,
        )
    try:
        resp = await _request_astraeus_plan(
            llm_client,
            messages=messages,
            native_system_prompt=prompts.astraeus_native_system_prompt(platform=platform),
            schema=_hydra_astraeus_plan_schema(),
            function_name="submit_hydra_plan",
            description="Submit the semantic turn relation, response branch, pending interaction state, and executable plan.",
            temperature=0.1,
            activity="planning",
            cache_namespace="hydra:astraeus",
        )
    except Exception as exc:
        timed_out = isinstance(exc, TimeoutError)
        _populate_llm_perf_debug(
            debug_out,
            before=perf_before,
            after=_llm_perf_snapshot(llm_client),
        )
        if isinstance(debug_out, dict):
            debug_out["planning_issue"] = "planning_timeout" if timed_out else "structured_plan_failed"
        return {
            "mode": "blocked" if timed_out else "unknown",
            "relation": "standalone",
            "topic": topic_value,
            "topic_shift": topic_shift_value,
            "goal": fallback_goal,
            "question": "",
            "pending_interaction": None,
            "steps": [],
        }
    _populate_llm_perf_debug(
        debug_out,
        before=perf_before,
        after=_llm_perf_snapshot(llm_client),
    )
    _populate_llm_reasoning_debug(debug_out, response=resp)
    raw = _coerce_text((resp.get("message", {}) or {}).get("content", "")).strip()
    if isinstance(debug_out, dict):
        debug_out["completion_chars"] = int(max(0, len(raw)))
    obj = _first_json_object(raw)
    if not isinstance(obj, dict):
        if isinstance(debug_out, dict):
            debug_out["planning_issue"] = "invalid_plan"
        return {
            "mode": "unknown",
            "relation": "standalone",
            "topic": topic_value,
            "topic_shift": topic_shift_value,
            "goal": fallback_goal,
            "question": "",
            "pending_interaction": None,
            "steps": [],
        }
    mode = str(obj.get("mode") or "").strip().lower()
    relation = str(obj.get("relation") or "standalone").strip().lower()
    if relation not in {"standalone", "confirm", "reject", "provide_details", "modify", "chat"}:
        relation = "standalone"
    topic = topic_value or _short_text(obj.get("topic"), limit=90)
    goal = _short_text(obj.get("goal"), limit=220) or fallback_goal
    question = _short_text(obj.get("question"), limit=320)
    pending_candidate = obj.get("pending_interaction")
    if isinstance(pending_candidate, dict):
        pending_candidate = dict(pending_candidate)
        pending_candidate["tool_hint"] = _canonical_tool_name(
            str(pending_candidate.get("tool_hint") or "").strip()
        )
    normalized_pending = pending_interaction_helpers.normalize_pending_interaction(
        pending_candidate,
        available_tool_ids=available_tool_ids,
    )
    normalized_current_pending = pending_interaction_helpers.normalize_pending_interaction(
        pending_interaction,
        available_tool_ids=available_tool_ids,
    )
    topic_shift = topic_shift_value
    raw_steps = obj.get("steps")
    if mode == "chat":
        return {
            "mode": "chat",
            "relation": relation,
            "topic": topic,
            "topic_shift": topic_shift,
            "goal": goal,
            "question": "",
            "pending_interaction": (
                normalized_pending
                if isinstance(normalized_pending, dict)
                and normalized_pending.get("kind") == "action_offer"
                else None
            ),
            "steps": [],
        }
    if mode == "reject":
        return {
            "mode": "reject",
            "relation": "reject",
            "topic": topic,
            "topic_shift": topic_shift,
            "goal": goal,
            "question": "",
            "pending_interaction": None,
            "steps": [],
        }
    if mode == "clarify":
        clarification = normalized_pending
        if clarification is None and relation in pending_interaction_helpers.PENDING_FOLLOWUP_RELATIONS:
            clarification = normalized_current_pending
        has_question = bool(
            isinstance(clarification, dict)
            and clarification.get("kind") == "clarification"
            and (
                question
                or clarification.get("missing_details")
                or clarification.get("choices")
                or clarification.get("question")
            )
        )
        if not has_question and isinstance(debug_out, dict):
            debug_out["planning_issue"] = "invalid_clarification"
        return {
            "mode": "clarify" if has_question else "blocked",
            "relation": relation if has_question else "standalone",
            "topic": topic,
            "topic_shift": topic_shift,
            "goal": goal,
            "question": question,
            "pending_interaction": clarification if has_question else None,
            "steps": [],
        }
    if raw_steps is None:
        raw_steps = []
    if not isinstance(raw_steps, list):
        return {
            "mode": "unknown",
            "relation": relation,
            "topic": topic,
            "topic_shift": topic_shift,
            "goal": goal,
            "question": question,
            "pending_interaction": normalized_pending,
            "steps": [],
        }
    out: List[Dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for idx, item in enumerate(raw_steps):
        step = _normalize_plan_step_candidate(
            item,
            index=idx,
            available_tool_ids=available_tool_ids,
        )
        if not isinstance(step, dict):
            continue
        if not _plan_step_has_valid_tool_hint(step):
            continue
        dedupe_key = (step.get("intent", ""), step.get("nl", ""))
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        out.append(step)
        if len(out) >= 12:
            break
    if mode == "execute":
        if out:
            return {
                "mode": "execute",
                "relation": relation,
                "topic": topic,
                "topic_shift": topic_shift,
                "goal": goal,
                "question": "",
                "pending_interaction": None,
                "steps": out,
            }
        if isinstance(debug_out, dict):
            debug_out["planning_issue"] = "no_valid_steps"
        return {
            "mode": "blocked",
            "relation": "standalone",
            "topic": topic,
            "topic_shift": topic_shift,
            "goal": goal,
            "question": question,
            "pending_interaction": None,
            "steps": [],
        }
    if out:
        return {
            "mode": "execute",
            "relation": relation,
            "topic": topic,
            "topic_shift": topic_shift,
            "goal": goal,
            "question": "",
            "pending_interaction": None,
            "steps": out,
        }
    return {
        "mode": "chat",
        "relation": relation,
        "topic": topic,
        "topic_shift": topic_shift,
        "goal": goal,
        "question": "",
        "pending_interaction": None,
        "steps": [],
    }


async def _review_execution_plan_for_completeness(
    *,
    llm_client: Any,
    platform: str,
    current_user_text: str,
    turn_request_text: str,
    goal: str,
    steps: List[Dict[str, str]],
    capability_catalog: str,
    available_tool_ids: set[str],
    platform_preamble: str,
) -> Dict[str, Any]:
    original_steps = [dict(step) for step in steps if isinstance(step, dict)]
    original_goal = _short_text(goal, limit=220) or _short_text(turn_request_text, limit=220) or "Fulfill the user request."
    if not original_steps:
        return {"goal": original_goal, "steps": original_steps}

    payload = {
        "current_user_message": _short_text(current_user_text, limit=420),
        "goal": original_goal,
        "steps": original_steps[:12],
        "available_capabilities": capability_catalog,
        "available_tool_ids": sorted(str(item) for item in available_tool_ids if str(item).strip())[:200],
    }
    messages: List[Dict[str, Any]] = [
        {
            "role": "system",
            "content": prompts.astraeus_plan_review_system_prompt(platform=platform),
        },
        {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
    ]
    messages = _with_platform_preamble(messages, platform_preamble=platform_preamble)
    try:
        resp = await _request_astraeus_plan(
            llm_client,
            messages=messages,
            native_system_prompt=prompts.astraeus_plan_review_native_system_prompt(platform=platform),
            schema=_hydra_plan_review_schema(),
            function_name="submit_reviewed_hydra_plan",
            description="Submit the reviewed executable plan.",
            temperature=0.0,
            activity="planning",
            cache_namespace="hydra:astraeus:review",
        )
    except Exception:
        return {"goal": original_goal, "steps": original_steps}

    raw = _coerce_text((resp.get("message", {}) or {}).get("content", "")).strip()
    obj = _first_json_object(raw)
    if not isinstance(obj, dict):
        return {"goal": original_goal, "steps": original_steps}

    revised_goal = _short_text(obj.get("goal"), limit=220) or original_goal
    raw_steps = obj.get("steps")
    if not isinstance(raw_steps, list):
        return {"goal": revised_goal, "steps": original_steps}

    out: List[Dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for idx, item in enumerate(raw_steps):
        step = _normalize_plan_step_candidate(
            item,
            index=idx,
            available_tool_ids=available_tool_ids,
        )
        if not isinstance(step, dict):
            continue
        if not _plan_step_has_valid_tool_hint(step):
            continue
        dedupe_key = (step.get("intent", ""), step.get("nl", ""))
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        out.append(step)
        if len(out) >= 12:
            break
    if not out:
        out = original_steps
    return {"goal": revised_goal, "steps": out}


def _execution_request_message(
    *, instruction: str, user_text: str, relation: str, history: List[Dict[str, Any]],
    verified_followup: bool = False,
) -> Dict[str, str]:
    """Keep prior answers out of the executor's dialogue. Planning already saw the conversation."""
    needs_context = (
        relation in pending_interaction_helpers.PENDING_FOLLOWUP_RELATIONS
        or state_core_helpers.references_previous_work(user_text)
        or _decision_requires_context(user_text, history)
    )
    if history and verified_followup:
        context = json.dumps([item["content"] for item in history], ensure_ascii=False)
        instruction = (
            "Modify the following successful request. Preserve its original subject at the same level of "
            "detail the user supplied. Apply the change to that subject, replacing only the values the "
            "user changes. Never replay earlier actions.\n"
            f"Prior user requests in order (reference only)\n{context}\n"
            "Include the resolved subject in the new tool call. Pass user-provided names and destinations "
            "as given in fields accepting labels. Let the tool resolve them. Omit unrequested settings. "
            "If multiple prior subjects match, stop.\n"
            f"Current change\n{instruction}"
        )
    elif history and needs_context:
        # Preserve reference material for a dependent step without demonstrating
        # previous completion messages as the desired response to a new command.
        context = json.dumps(history, ensure_ascii=False, separators=(",", ":"))
        instruction = (
            "Prior conversation for resolving references only. Earlier replies are not results from this turn.\n"
            f"{context}\n\nCurrent step to execute:\n{instruction}"
        )
    return {"role": "user", "content": instruction}


async def _run_thanatos_step(
    *,
    llm_client: Any,
    thanatos_messages: List[Dict[str, Any]],
    max_tokens: Optional[int],
    native_tools: Optional[List[Dict[str, Any]]] = None,
    debug_out: Optional[Dict[str, Any]] = None,
) -> tuple[str, float, Optional[Dict[str, Any]]]:
    started = time.perf_counter()
    text = ""
    native_tool_call: Optional[Dict[str, Any]] = None
    perf_before = _llm_perf_snapshot(llm_client)
    if isinstance(debug_out, dict):
        _populate_llm_prompt_debug(debug_out, messages=thanatos_messages)
    try:
        chat_kwargs = {
            "messages": thanatos_messages,
            "temperature": 0.2,
            "activity": "execution",
            "cache_namespace": "hydra:thanatos",
            **_chat_with_optional_max_tokens_kwargs(
                max_tokens=max_tokens,
                minimum=1,
                fallback=1,
            ),
        }
        if native_tools:
            chat_kwargs["tools"] = native_tools
        thanatos_resp = await llm_client.chat(**chat_kwargs)
        message = thanatos_resp.get("message") or {}
        text = _coerce_text(message.get("content", "")).strip()
        raw_tool_calls = message.get("tool_calls")
        _populate_llm_reasoning_debug(debug_out, response=thanatos_resp)
        if isinstance(raw_tool_calls, list) and len(raw_tool_calls) == 1:
            raw_call = raw_tool_calls[0]
            if isinstance(raw_call, dict):
                function = raw_call.get("function")
                function_map = function if isinstance(function, dict) else {}
                function_name = str(
                    function_map.get("name")
                    or raw_call.get("name")
                    or (function if isinstance(function, str) else "")
                    or ""
                ).strip()
                raw_arguments = function_map.get("arguments", raw_call.get("arguments", {}))
                if isinstance(raw_arguments, str):
                    try:
                        parsed_arguments = json.loads(raw_arguments)
                    except Exception:
                        parsed_arguments = None
                else:
                    parsed_arguments = raw_arguments
                if function_name and isinstance(parsed_arguments, dict):
                    native_tool_call = {
                        "function": function_name,
                        "arguments": dict(parsed_arguments),
                    }
        if native_tools and native_tool_call is None:
            text = ""
    except Exception:
        text = ""
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    if isinstance(debug_out, dict):
        debug_out["completion_chars"] = int(max(0, len(text)))
        debug_out["wall_ms"] = int(max(0.0, elapsed_ms))
        debug_out["native_tools_requested"] = bool(native_tools)
        debug_out["native_tool_call"] = bool(native_tool_call)
    _populate_llm_perf_debug(
        debug_out,
        before=perf_before,
        after=_llm_perf_snapshot(llm_client),
    )
    return text, elapsed_ms, native_tool_call


def _estimate_text_tokens_approx(text: Any) -> int:
    content = _coerce_text(text).strip()
    if not content:
        return 0
    chars = len(content)
    words = len(re.findall(r"\S+", content))
    chars_tokens = max(1, (chars + 3) // 4)
    words_tokens = max(0, (words * 13 + 9) // 10)
    return max(chars_tokens, words_tokens)


def _estimate_message_tokens_approx(content: Any) -> int:
    return _estimate_text_tokens_approx(content) + _CHAT_ESTIMATE_MESSAGE_OVERHEAD_TOKENS


def _llm_perf_snapshot(llm_client: Any) -> Dict[str, Any]:
    getter = getattr(llm_client, "get_perf_stats", None)
    if not callable(getter):
        return {}
    try:
        stats = getter(reset=False)
    except Exception:
        return {}
    return dict(stats) if isinstance(stats, dict) else {}


def _llm_perf_delta(before: Dict[str, Any], after: Dict[str, Any], key: str) -> float:
    try:
        return float((after or {}).get(key) or 0) - float((before or {}).get(key) or 0)
    except Exception:
        return 0.0


def _llm_response_reasoning(response: Any) -> str:
    if not isinstance(response, dict):
        return ""
    message = response.get("message") if isinstance(response.get("message"), dict) else {}
    for key in ("reasoning_content", "thinking"):
        text = _coerce_text(message.get(key)).strip()
        if text:
            return text
    reasoning = message.get("reasoning")
    if isinstance(reasoning, dict):
        for key in ("content", "text", "thinking", "reasoning_content"):
            text = _coerce_text(reasoning.get(key)).strip()
            if text:
                return text
    return ""


def _reasoning_summary(text: Any, *, limit: int = HYDRA_REASONING_SUMMARY_MAX_CHARS) -> str:
    compact = " ".join(_coerce_text(text).split()).strip()
    if not compact:
        return ""
    max_chars = max(24, int(limit or HYDRA_REASONING_SUMMARY_MAX_CHARS))
    if len(compact) <= max_chars:
        return compact
    clipped = compact[: max(1, max_chars - 1)].rstrip(" ,;:-")
    return f"{clipped}…"


def _populate_llm_reasoning_debug(
    debug_out: Optional[Dict[str, Any]],
    *,
    response: Any,
) -> None:
    if not isinstance(debug_out, dict):
        return
    raw = _llm_response_reasoning(response)
    if not raw:
        return
    truncated = len(raw) > HYDRA_REASONING_LEDGER_MAX_CHARS
    content = raw[:HYDRA_REASONING_LEDGER_MAX_CHARS].strip()
    if not content:
        return
    debug_out["reasoning_content"] = content
    debug_out["reasoning_summary"] = _reasoning_summary(content)
    debug_out["reasoning_chars"] = len(raw)
    if truncated:
        debug_out["reasoning_truncated"] = True


def _hydra_reasoning_traces(
    *,
    astraeus_debug: Dict[str, Any],
    thanatos_debug: Dict[str, Any],
    hermes_chat_debug: Dict[str, Any],
    hermes_final_debug: Dict[str, Any],
) -> List[Dict[str, Any]]:
    traces: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for role, label, debug in (
        ("astraeus", "Astraeus planning", astraeus_debug),
        ("thanatos", "Thanatos tool selection", thanatos_debug),
        ("hermes_chat", "Hermes conversation", hermes_chat_debug),
        ("hermes_final", "Hermes final response", hermes_final_debug),
    ):
        if not isinstance(debug, dict):
            continue
        content = str(debug.get("reasoning_content") or "").strip()
        if not content or content in seen:
            continue
        seen.add(content)
        trace: Dict[str, Any] = {
            "role": role,
            "label": label,
            "summary": str(debug.get("reasoning_summary") or _reasoning_summary(content)).strip(),
            "content": content,
        }
        if bool(debug.get("reasoning_truncated")):
            trace["truncated"] = True
        traces.append(trace)
    return traces


def _debug_without_reasoning_content(debug: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(debug) if isinstance(debug, dict) else {}
    out.pop("reasoning_content", None)
    return out


def _populate_llm_prompt_debug(
    debug_out: Optional[Dict[str, Any]],
    *,
    messages: List[Dict[str, Any]],
    dynamic_payload: Optional[Dict[str, Any]] = None,
    static_payload: Optional[Dict[str, Any]] = None,
) -> None:
    if not isinstance(debug_out, dict):
        return
    prompt_chars = 0
    prompt_tokens_est = _CHAT_ESTIMATE_REQUEST_OVERHEAD_TOKENS
    for msg in messages or []:
        if not isinstance(msg, dict):
            continue
        content = _coerce_text(msg.get("content")).strip()
        prompt_chars += len(content)
        prompt_tokens_est += _estimate_message_tokens_approx(content)
    debug_out.update(
        {
            "message_count": int(len(messages or [])),
            "prompt_chars": int(max(0, prompt_chars)),
            "prompt_tokens_est": int(max(0, prompt_tokens_est)),
        }
    )
    if isinstance(static_payload, dict) and static_payload:
        static_text = json.dumps(static_payload, ensure_ascii=False, separators=(",", ":"), default=str)
        debug_out["static_payload_chars"] = int(max(0, len(static_text)))
    if isinstance(dynamic_payload, dict) and dynamic_payload:
        dynamic_text = json.dumps(dynamic_payload, ensure_ascii=False, separators=(",", ":"), default=str)
        debug_out["dynamic_payload_chars"] = int(max(0, len(dynamic_text)))


def _populate_llm_perf_debug(
    debug_out: Optional[Dict[str, Any]],
    *,
    before: Dict[str, Any],
    after: Dict[str, Any],
) -> None:
    if not isinstance(debug_out, dict) or not isinstance(after, dict) or not after:
        return
    prompt_tokens = max(0, int(round(_llm_perf_delta(before, after, "prompt_tokens"))))
    completion_tokens = max(0, int(round(_llm_perf_delta(before, after, "completion_tokens"))))
    total_tokens = max(0, int(round(_llm_perf_delta(before, after, "total_tokens"))))
    calls = max(0, int(round(_llm_perf_delta(before, after, "calls"))))
    elapsed = max(0.0, _llm_perf_delta(before, after, "elapsed"))
    prompt_elapsed = max(0.0, _llm_perf_delta(before, after, "prompt_elapsed"))
    completion_elapsed = max(0.0, _llm_perf_delta(before, after, "completion_elapsed"))
    if prompt_tokens:
        debug_out["prompt_tokens"] = prompt_tokens
    if completion_tokens:
        debug_out["completion_tokens"] = completion_tokens
    if total_tokens:
        debug_out["total_tokens"] = total_tokens
    if calls:
        debug_out["calls"] = calls
    if elapsed:
        debug_out["llm_elapsed_ms"] = int(round(elapsed * 1000.0))
    if prompt_elapsed:
        debug_out["prompt_ms"] = int(round(prompt_elapsed * 1000.0))
    if completion_elapsed:
        debug_out["completion_ms"] = int(round(completion_elapsed * 1000.0))
    speed_basis = str((after or {}).get("speed_basis") or "").strip()
    if speed_basis:
        debug_out["speed_basis"] = speed_basis


def _suggest_context_window_size(needed_tokens: int) -> int:
    target = max(1, int(needed_tokens or 0))
    for size in _CHAT_ESTIMATE_STANDARD_WINDOWS:
        if target <= size:
            return int(size)
    return int(((target + 1023) // 1024) * 1024)


def _seed_user_text_for_context_estimate(
    *,
    user_text: str,
    chat_history: List[Dict[str, str]],
) -> tuple[str, str]:
    direct = _short_text(_coerce_text(user_text), limit=260).strip()
    if direct:
        return direct, "current_user_text"

    for item in reversed(chat_history):
        if str(item.get("role") or "").strip().lower() != "user":
            continue
        content = _short_text(_coerce_text(item.get("content")), limit=260).strip()
        if content:
            return content, "recent_user_turn"

    return "Hey Tater, can you help me with this?", "default_seed"


def _status_row_profile_text(row: Dict[str, Any]) -> str:
    name = _coerce_text((row or {}).get("name")).strip().lower()
    description = _coerce_text((row or {}).get("description")).strip().lower()
    return " ".join(part for part in [name, description] if part).strip()


def _estimate_capability_context_reserve_tokens(
    *,
    verbas_rows: List[Dict[str, Any]],
    cores_rows: List[Dict[str, Any]],
    portals_rows: List[Dict[str, Any]],
) -> Dict[str, Any]:
    enabled_verba_rows = [row for row in (verbas_rows or []) if _status_bool((row or {}).get("enabled"), default=False)]
    running_core_rows = [row for row in (cores_rows or []) if _status_bool((row or {}).get("running"), default=False)]
    connected_portal_rows = [row for row in (portals_rows or []) if _status_bool((row or {}).get("connected"), default=False)]

    high_context_verba_count = 0
    medium_context_verba_count = 0
    high_context_examples: List[str] = []
    for row in enabled_verba_rows:
        profile = _status_row_profile_text(row)
        if any(keyword in profile for keyword in _CHAT_ESTIMATE_HIGH_CONTEXT_VERBA_KEYWORDS):
            high_context_verba_count += 1
            if len(high_context_examples) < 4:
                label = _short_text(_coerce_text((row or {}).get("name")), limit=36).strip()
                if label:
                    high_context_examples.append(label)
            continue
        if any(keyword in profile for keyword in _CHAT_ESTIMATE_MEDIUM_CONTEXT_VERBA_KEYWORDS):
            medium_context_verba_count += 1

    heavy_core_count = 0
    for row in running_core_rows:
        profile = _status_row_profile_text(row)
        if any(keyword in profile for keyword in _CHAT_ESTIMATE_HEAVY_CORE_KEYWORDS):
            heavy_core_count += 1

    enabled_verbas = len(enabled_verba_rows)
    running_cores = len(running_core_rows)
    connected_portals = len(connected_portal_rows)

    capability_tokens = 0
    if enabled_verbas or running_cores or connected_portals:
        capability_tokens += 128
    capability_tokens += enabled_verbas * 120
    capability_tokens += running_cores * 180
    capability_tokens += connected_portals * 48
    capability_tokens += high_context_verba_count * 280
    capability_tokens += medium_context_verba_count * 120
    capability_tokens += heavy_core_count * 110
    capability_tokens = max(0, min(16000, int(capability_tokens)))

    burst_tokens = 0
    burst_tokens += high_context_verba_count * 260
    burst_tokens += max(0, high_context_verba_count - 1) * 120
    burst_tokens += medium_context_verba_count * 90
    burst_tokens += heavy_core_count * 90
    burst_tokens += max(0, enabled_verbas - 4) * 45
    burst_tokens += running_cores * 70
    burst_tokens = max(0, min(12000, int(burst_tokens)))

    return {
        "capability_tokens": capability_tokens,
        "burst_tokens": burst_tokens,
        "enabled_verbas": int(enabled_verbas),
        "running_cores": int(running_cores),
        "connected_portals": int(connected_portals),
        "high_context_verbas": int(high_context_verba_count),
        "medium_context_verbas": int(medium_context_verba_count),
        "heavy_cores": int(heavy_core_count),
        "high_context_verba_examples": high_context_examples,
    }


def estimate_hydra_chat_context_window(
    *,
    platform: str,
    history_messages: List[Dict[str, Any]],
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]] = None,
    redis_client: Any = None,
    scope: str = "",
    origin: Optional[Dict[str, Any]] = None,
    platform_preamble: str = "",
    user_text: str = "",
) -> Dict[str, Any]:
    r = redis_client or default_redis
    normalized_platform = normalize_platform(platform) or str(platform or "").strip().lower() or "webui"
    origin_payload = dict(origin) if isinstance(origin, dict) else {}
    resolved_scope = _resolve_hydra_scope(normalized_platform, scope, origin_payload)

    compact_history = _compact_history(history_messages or [])
    chat_history = _chat_history_window(compact_history, max_items=_configured_chat_history_max_items(r))
    history_message_count = len(chat_history)

    memory_context_payload = _memory_context_payload(
        redis_client=r,
        platform=normalized_platform,
        scope=resolved_scope,
        origin=origin_payload,
        user_text=user_text,
        request_text=user_text,
    )
    chat_core_context = _core_system_prompt_message(
        role="chat",
        platform=normalized_platform,
        scope=resolved_scope,
        origin=origin_payload,
        redis_client=r,
        memory_context_payload=memory_context_payload,
        user_text=user_text,
        request_text=user_text,
    )
    chat_system_prompt = _chat_fallback_system_prompt(normalized_platform)
    status_prompt = ""
    clean_preamble = _sanitize_platform_preamble(normalized_platform, platform_preamble)
    seeded_user_text, seed_source = _seed_user_text_for_context_estimate(
        user_text=user_text,
        chat_history=chat_history,
    )
    verbas_rows = _collect_verbas_status_rows(
        registry=registry,
        enabled_predicate=enabled_predicate,
    )
    portals_rows = _collect_portals_status_rows(
        redis_client=r,
        platform=normalized_platform,
    )
    cores_rows = _collect_cores_status_rows(redis_client=r)
    context_reserve = _estimate_capability_context_reserve_tokens(
        verbas_rows=verbas_rows,
        cores_rows=cores_rows,
        portals_rows=portals_rows,
    )
    capability_reserve_tokens = int(max(0, context_reserve.get("capability_tokens") or 0))
    burst_reserve_tokens = int(max(0, context_reserve.get("burst_tokens") or 0))
    high_context_verba_count = int(max(0, context_reserve.get("high_context_verbas") or 0))
    medium_context_verba_count = int(max(0, context_reserve.get("medium_context_verbas") or 0))
    heavy_core_count = int(max(0, context_reserve.get("heavy_cores") or 0))
    high_context_verba_examples = list(context_reserve.get("high_context_verba_examples") or [])[:4]

    base_messages: List[Dict[str, str]] = [{"role": "system", "content": chat_system_prompt}]
    if chat_core_context:
        base_messages.append({"role": "system", "content": chat_core_context})
    if clean_preamble:
        base_messages = _with_platform_preamble(base_messages, platform_preamble=clean_preamble)
    base_messages.extend(chat_history)
    base_messages.append({"role": "user", "content": seeded_user_text})

    prompt_tokens = _CHAT_ESTIMATE_REQUEST_OVERHEAD_TOKENS
    prompt_chars = 0
    for msg in base_messages:
        content = _coerce_text(msg.get("content")).strip()
        prompt_chars += len(content)
        prompt_tokens += _estimate_message_tokens_approx(content)

    history_tokens = 0
    history_chars = 0
    for msg in chat_history:
        content = _coerce_text(msg.get("content")).strip()
        history_chars += len(content)
        history_tokens += _estimate_message_tokens_approx(content)

    user_tokens = _estimate_message_tokens_approx(seeded_user_text)
    user_chars = len(seeded_user_text)
    system_tokens = _estimate_message_tokens_approx(chat_system_prompt)
    status_tokens = _estimate_message_tokens_approx(status_prompt) if status_prompt else 0
    core_context_tokens = _estimate_message_tokens_approx(chat_core_context) if chat_core_context else 0
    preamble_tokens = _estimate_message_tokens_approx(clean_preamble) if clean_preamble else 0

    completion_cap_tokens = 1400 + min(1000, (burst_reserve_tokens + 2) // 3)
    completion_budget_tokens = max(
        192,
        min(
            int(completion_cap_tokens),
            ((prompt_tokens * 35 + 99) // 100) + (capability_reserve_tokens // 12),
        ),
    )
    minimum_context_tokens = prompt_tokens + completion_budget_tokens + capability_reserve_tokens
    recommended_margin_tokens = max(256, (minimum_context_tokens * 20 + 99) // 100)
    recommended_context_tokens = minimum_context_tokens + recommended_margin_tokens + burst_reserve_tokens
    minimum_context_window = _suggest_context_window_size(minimum_context_tokens)
    recommended_context_window = _suggest_context_window_size(recommended_context_tokens)
    enabled_verbas = int(max(0, context_reserve.get("enabled_verbas") or 0))
    connected_portals = int(max(0, context_reserve.get("connected_portals") or 0))
    running_cores = int(max(0, context_reserve.get("running_cores") or 0))

    return {
        "platform": normalized_platform,
        "prompt_tokens": int(max(0, prompt_tokens)),
        "prompt_chars": int(max(0, prompt_chars)),
        "completion_budget_tokens": int(max(0, completion_budget_tokens)),
        "minimum_context_tokens": int(max(0, minimum_context_tokens)),
        "recommended_context_tokens": int(max(0, recommended_context_tokens)),
        "minimum_context_window": int(max(0, minimum_context_window)),
        "recommended_context_window": int(max(0, recommended_context_window)),
        "capability_context_reserve_tokens": int(max(0, capability_reserve_tokens)),
        "burst_context_reserve_tokens": int(max(0, burst_reserve_tokens)),
        "message_count": int(len(base_messages)),
        "history_messages": int(history_message_count),
        "max_history_messages": int(history_message_count),
        "enabled_verbas": int(enabled_verbas),
        "connected_portals": int(connected_portals),
        "running_cores": int(running_cores),
        "seed_source": seed_source,
        "breakdown": {
            "system_tokens": int(max(0, system_tokens)),
            "status_tokens": int(max(0, status_tokens)),
            "core_context_tokens": int(max(0, core_context_tokens)),
            "platform_preamble_tokens": int(max(0, preamble_tokens)),
            "history_tokens": int(max(0, history_tokens)),
            "user_tokens": int(max(0, user_tokens)),
            "capability_reserve_tokens": int(max(0, capability_reserve_tokens)),
            "burst_reserve_tokens": int(max(0, burst_reserve_tokens)),
            "high_context_verbas": int(max(0, high_context_verba_count)),
            "medium_context_verbas": int(max(0, medium_context_verba_count)),
            "heavy_cores": int(max(0, heavy_core_count)),
            "high_context_verba_examples": high_context_verba_examples,
            "recommended_margin_tokens": int(max(0, recommended_margin_tokens)),
            "history_chars": int(max(0, history_chars)),
            "user_chars": int(max(0, user_chars)),
        },
    }


async def _run_chat_fallback_reply(
    *,
    llm_client: Any,
    platform: str,
    user_text: str,
    history: List[Dict[str, Any]],
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]],
    redis_client: Any,
    memory_context_message: str,
    pending_interaction: Optional[Dict[str, Any]],
    platform_preamble: str,
    max_history_items: int,
    max_tokens: Optional[int],
    debug_out: Optional[Dict[str, Any]] = None,
    stream_callback: Optional[Callable[[str], Any]] = None,
) -> Dict[str, Any]:
    del registry, enabled_predicate, redis_client
    chat_history = _chat_history_window(history, max_items=max_history_items)
    messages: List[Dict[str, Any]] = [
        {"role": "system", "content": _chat_fallback_system_prompt(platform)},
    ]
    pending_for_response = (
        dict(pending_interaction)
        if isinstance(pending_interaction, dict)
        and str(pending_interaction.get("kind") or "").strip().lower() == "action_offer"
        else None
    )
    messages = _with_platform_preamble(messages, platform_preamble=platform_preamble)
    messages.extend(chat_history)
    if pending_for_response:
        guidance_payload = {
            "kind": "action_offer",
            "goal": _short_text(pending_for_response.get("goal"), limit=240),
            "known_details": pending_for_response.get("known_details") or [],
            "missing_details": pending_for_response.get("missing_details") or [],
            "choices": pending_for_response.get("choices") or [],
            "question": _short_text(pending_for_response.get("question"), limit=320),
        }
        messages.append(
            {
                "role": "system",
                "content": (
                    "Optional conversational action-offer guidance:\n"
                    + json.dumps(
                        guidance_payload,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        default=str,
                    )
                    + "\nNaturally include the offer in the response and make clear that it awaits the user's choice or approval. "
                    "Do not claim the action started or completed. Do not mention tools, internal roles, or this guidance."
                ),
            }
        )
    if memory_context_message:
        messages.append({"role": "system", "content": memory_context_message})
    messages.append({"role": "system", "content": _current_datetime_context_message()})
    messages.append({"role": "user", "content": str(user_text or "")})
    if isinstance(debug_out, dict):
        prompt_chars = sum(len(str((msg or {}).get("content") or "")) for msg in messages if isinstance(msg, dict))
        debug_out.update(
            {
                "message_count": len(messages),
                "history_messages": len(chat_history),
                "prompt_chars": int(max(0, prompt_chars)),
                "pending_action_offer": bool(pending_for_response),
            }
        )
    try:
        resp = await llm_client.chat(
            messages=messages,
            temperature=0.4,
            activity="chat",
            cache_namespace="hydra:hermes:chat",
            stream_callback=stream_callback,
            **_chat_with_optional_max_tokens_kwargs(
                max_tokens=max_tokens,
                minimum=64,
                fallback=220,
            ),
        )
    except Exception as exc:
        provider = str(getattr(llm_client, "provider", "") or "").strip().lower()
        host = str(getattr(llm_client, "host", "") or "").strip().lower()
        if provider == "spud_link":
            response_text = (
                "I couldn't reach the main Tater's model just now. "
                "Please try again in a moment."
            )
        elif provider == "llama_cpp" or host.startswith("llama-cpp://"):
            detail = _short_text(str(exc) or type(exc).__name__, limit=420)
            if not detail:
                detail = type(exc).__name__
            response_text = (
                "Local model failed to load or run: "
                f"{detail}. Check the model ID/path, install/update the local model dependencies, "
                "and restart Tater after changing dependencies."
            )
        else:
            response_text = ""
        return {"text": response_text, "pending_interaction": None}
    _populate_llm_reasoning_debug(debug_out, response=resp)
    response_text = _coerce_text((resp.get("message", {}) or {}).get("content", "")).strip()
    return {
        "text": response_text,
        "pending_interaction": pending_for_response if response_text else None,
    }


def _turn_goal_for_state(*, current_user_text: str, turn_request_text: str) -> str:
    goal = _short_text((turn_request_text or current_user_text or "").strip(), limit=180)
    return goal or "Fulfill the user request."


def _state_list(value: Any, *, max_items: int, item_limit: int) -> List[str]:
    return state_core_helpers.state_list(
        value,
        max_items=max_items,
        item_limit=item_limit,
        coerce_text_fn=_coerce_text,
        short_text_fn=_short_text,
    )


def _state_next_step(value: Any) -> str:
    return state_core_helpers.state_next_step(
        value,
        coerce_text_fn=_coerce_text,
        short_text_fn=_short_text,
    )


def _state_plan_steps(value: Any, *, max_items: int = 12) -> List[Dict[str, str]]:
    if not isinstance(value, list):
        return []
    out: List[Dict[str, str]] = []
    for idx, item in enumerate(value):
        if not isinstance(item, dict):
            continue
        intent = _short_text(item.get("intent"), limit=96)
        nl = _short_text(item.get("nl"), limit=200)
        if not intent and not nl:
            continue
        if not intent:
            intent = nl
        if not nl:
            nl = intent
        step_id = _short_text(item.get("id"), limit=24) or f"s{idx + 1}"
        out.append({"id": step_id, "intent": intent, "nl": nl})
        if len(out) >= max_items:
            break
    return out


def _state_result_memory(
    value: Any,
    *,
    max_sets: Optional[int] = None,
    max_items: Optional[int] = None,
) -> List[Dict[str, Any]]:
    sets_limit = max(1, int(max_sets or RESULT_MEMORY_MAX_SETS or DEFAULT_RESULT_MEMORY_MAX_SETS))
    items_limit = max(1, int(max_items or RESULT_MEMORY_MAX_ITEMS or DEFAULT_RESULT_MEMORY_MAX_ITEMS))
    if not isinstance(value, list):
        return []
    out: List[Dict[str, Any]] = []
    for idx, item in enumerate(value):
        if not isinstance(item, dict):
            continue
        result_set_id = _short_text(item.get("result_set_id"), limit=18) or f"rs{idx + 1}"
        tool_name = _short_text(item.get("tool"), limit=64) or "tool"
        summary = _short_text(item.get("summary"), limit=180)
        query = _short_text(item.get("query"), limit=180)
        request = _short_text(item.get("request"), limit=180)
        normalized_items: List[Dict[str, str]] = []
        raw_items = item.get("items") if isinstance(item.get("items"), list) else []
        for item_idx, raw_result_item in enumerate(raw_items):
            if not isinstance(raw_result_item, dict):
                continue
            item_ref = _short_text(raw_result_item.get("item_ref"), limit=12) or f"#{item_idx + 1}"
            title = _short_text(raw_result_item.get("title"), limit=120)
            locator = _short_text(raw_result_item.get("locator"), limit=220)
            preview = _short_text(raw_result_item.get("preview"), limit=180)
            compact_item: Dict[str, str] = {"item_ref": item_ref}
            if title:
                compact_item["title"] = title
            if locator:
                compact_item["locator"] = locator
            if preview and preview != title:
                compact_item["preview"] = preview
            if len(compact_item) <= 1:
                continue
            normalized_items.append(compact_item)
            if len(normalized_items) >= items_limit:
                break
        if not any((summary, query, request, normalized_items)):
            continue
        compact_set: Dict[str, Any] = {
            "result_set_id": result_set_id,
            "tool": tool_name,
        }
        if summary:
            compact_set["summary"] = summary
        if query:
            compact_set["query"] = query
        if request:
            compact_set["request"] = request
        if normalized_items:
            compact_set["items"] = normalized_items
        out.append(compact_set)
        if len(out) >= sets_limit:
            break
    return out


def _normalize_agent_state(state: Optional[Dict[str, Any]], *, fallback_goal: str) -> Dict[str, Any]:
    normalized = state_core_helpers.normalize_agent_state(
        state,
        fallback_goal=fallback_goal,
        coerce_text_fn=_coerce_text,
        short_text_fn=_short_text,
        state_list_fn=lambda value, max_items, item_limit: _state_list(
            value,
            max_items=max_items,
            item_limit=item_limit,
        ),
        state_next_step_fn=_state_next_step,
    )
    source = state if isinstance(state, dict) else {}
    plan_steps = _state_plan_steps(source.get("plan_steps"), max_items=12)
    normalized["plan_steps"] = plan_steps
    result_memory = _state_result_memory(
        source.get("result_memory"),
        max_sets=RESULT_MEMORY_MAX_SETS,
        max_items=RESULT_MEMORY_MAX_ITEMS,
    )
    normalized["result_memory"] = result_memory
    if plan_steps:
        if not normalized.get("plan"):
            normalized["plan"] = [_render_plan_line(step) for step in plan_steps if _render_plan_line(step)]
        if not normalized.get("next_step"):
            normalized["next_step"] = _render_plan_line(plan_steps[0])
    return normalized


def _compact_agent_state_json(state: Optional[Dict[str, Any]], *, fallback_goal: str, limit: int) -> str:
    return state_store.compact_agent_state_json(
        state,
        fallback_goal=fallback_goal,
        limit=limit,
        normalize_agent_state_fn=lambda s, fallback_goal: _normalize_agent_state(s, fallback_goal=fallback_goal),
        short_text_fn=_short_text,
    )


def _agent_state_prompt_message(state: Optional[Dict[str, Any]], *, fallback_goal: str) -> str:
    return state_store.agent_state_prompt_message(
        state,
        fallback_goal=fallback_goal,
        prompt_max_chars=AGENT_STATE_PROMPT_MAX_CHARS,
        compact_agent_state_json_fn=_compact_agent_state_json,
    )


def _agent_state_hash(state: Optional[Dict[str, Any]], *, fallback_goal: str) -> str:
    return state_store.agent_state_hash(
        state,
        fallback_goal=fallback_goal,
        ledger_max_chars=AGENT_STATE_LEDGER_MAX_CHARS,
        compact_agent_state_json_fn=_compact_agent_state_json,
    )


def _load_persistent_agent_state(
    *,
    redis_client: Any,
    platform: str,
    scope: str,
) -> Optional[Dict[str, Any]]:
    del redis_client, platform, scope
    # Stateless-by-turn mode: do not carry Hydra state across user turns.
    return None


def _save_persistent_agent_state(
    *,
    redis_client: Any,
    platform: str,
    scope: str,
    state: Optional[Dict[str, Any]],
) -> None:
    del redis_client, platform, scope, state
    # Stateless-by-turn mode: do not persist Hydra state between turns.
    return None


def _new_agent_state(goal: str) -> Dict[str, Any]:
    return state_core_helpers.new_agent_state(
        goal,
        normalize_agent_state_fn=_normalize_agent_state,
    )


def _initial_agent_state_for_turn_from_topic_signal(
    *,
    prior_state: Optional[Dict[str, Any]],
    current_user_text: str,
    turn_request_text: str,
    topic_shift_new_topic: bool,
) -> Dict[str, Any]:
    goal = _turn_goal_for_state(
        current_user_text=current_user_text,
        turn_request_text=turn_request_text,
    )
    if not isinstance(prior_state, dict):
        return _new_agent_state(goal)
    if bool(topic_shift_new_topic):
        return _new_agent_state(goal)
    merged = _normalize_agent_state(prior_state, fallback_goal=goal)
    merged["goal"] = goal
    return merged


def _clear_state_plan_for_new_turn(
    *,
    agent_state: Optional[Dict[str, Any]],
    fallback_goal: str,
) -> Dict[str, Any]:
    state = dict(agent_state) if isinstance(agent_state, dict) else {}
    state["goal"] = _short_text(fallback_goal, limit=180) or _short_text(state.get("goal"), limit=180) or "Fulfill the user request."
    state["plan"] = []
    state["plan_steps"] = []
    state["next_step"] = ""
    return _normalize_agent_state(state, fallback_goal=fallback_goal)


def _state_add_line(state_list: List[str], line: str, *, max_items: int) -> List[str]:
    return thanatos_state.state_add_line(
        state_list,
        line,
        max_items=max_items,
        short_text_fn=_short_text,
    )


def _tool_history_line(
    *,
    tool_call: Optional[Dict[str, Any]],
    tool_result: Optional[Dict[str, Any]],
) -> str:
    return thanatos_state.tool_history_line(
        tool_call=tool_call,
        tool_result=tool_result,
        short_text_fn=_short_text,
    )


def _compact_tool_result_for_thanatos(tool_result: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    return thanatos_state.compact_tool_result_for_thanatos(
        tool_result,
        short_text_fn=_short_text,
    )


async def _run_thanatos_state_update(
    *,
    llm_client: Any,
    platform: str,
    user_request: str,
    prior_state: Optional[Dict[str, Any]],
    tool_call: Optional[Dict[str, Any]],
    tool_result: Optional[Dict[str, Any]],
    max_tokens: Optional[int] = None,
    structured_plan_step: Optional[Dict[str, Any]] = None,
    mode_out: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    return await thanatos_state.run_thanatos_state_update(
        llm_client=llm_client,
        platform=platform,
        user_request=user_request,
        prior_state=prior_state,
        tool_call=tool_call,
        tool_result=tool_result,
        max_tokens=max_tokens,
        structured_plan_step=structured_plan_step,
        mode_out=mode_out,
        normalize_agent_state_fn=lambda s, fallback_goal: _normalize_agent_state(s, fallback_goal=fallback_goal),
        configured_thanatos_max_tokens_fn=(lambda: None),
        coerce_text_fn=_coerce_text,
        first_json_object_fn=_first_json_object,
        state_add_line_fn=lambda items, line, max_items: _state_add_line(items, line, max_items=max_items),
        tool_history_line_fn=lambda call, result: _tool_history_line(tool_call=call, tool_result=result),
        short_text_fn=_short_text,
        is_low_information_text_fn=_is_low_information_text,
        state_list_fn=lambda values, max_items, item_limit: _state_list(values, max_items=max_items, item_limit=item_limit),
    )


def _state_first_open_question(state: Optional[Dict[str, Any]]) -> str:
    return thanatos_state.state_first_open_question(
        state,
        short_text_fn=_short_text,
    )


def _state_best_effort_answer(
    *,
    state: Optional[Dict[str, Any]],
    draft_response: str,
    tool_result: Optional[Dict[str, Any]],
) -> str:
    return thanatos_state.state_best_effort_answer(
        state=state,
        draft_response=draft_response,
        tool_result=tool_result,
        short_text_fn=_short_text,
        is_low_information_text_fn=_is_low_information_text,
    )


_INCOMPLETE_FINAL_ACTION_RE = re.compile(
    r"\b("
    r"i(?:'|\u2019)ll|"
    r"i will|"
    r"i am going to|"
    r"i(?:'|\u2019)m going to|"
    r"let me|"
    r"first,?\s+i(?:'|\u2019)ll|"
    r"next,?\s+i(?:'|\u2019)ll|"
    r"now,?\s+i(?:'|\u2019)ll|"
    r"i can do that"
    r")\b",
    flags=re.IGNORECASE,
)
_INCOMPLETE_FINAL_WORK_VERB_RE = re.compile(
    r"\b(create|write|run|start|host|check|search|look|inspect|install|update|build|fix|"
    r"download|open|fetch|read|list|make|save|deploy|generate)\b",
    flags=re.IGNORECASE,
)
_COMPLETE_FINAL_SIGNAL_RE = re.compile(
    r"\b(done|finished|completed|created|saved|updated|started|hosted|running at|"
    r"available at|here is|here are|i found|i created|i saved|i updated|i started|"
    r"i(?:'|\u2019)ve created|i(?:'|\u2019)ve saved|i(?:'|\u2019)ve updated)\b",
    flags=re.IGNORECASE,
)


def _incomplete_final_answer_heuristic(
    *,
    final_text: str,
    continue_allowed: bool,
) -> bool:
    if not continue_allowed:
        return False
    text = _coerce_text(final_text).strip()
    tail = text[-700:] if text else ""
    if tail and tail.rstrip().endswith("?"):
        return False
    if tail and _COMPLETE_FINAL_SIGNAL_RE.search(tail):
        return False
    if not tail:
        return False
    return bool(_INCOMPLETE_FINAL_ACTION_RE.search(tail) and _INCOMPLETE_FINAL_WORK_VERB_RE.search(tail))


async def _should_auto_continue_head_response(
    *,
    llm_client: Any,
    platform: str,
    head: str,
    user_text: str,
    final_text: str,
    continue_allowed: bool,
    enabled: bool,
) -> bool:
    if not enabled or not continue_allowed:
        return False

    heuristic = _incomplete_final_answer_heuristic(
        final_text=final_text,
        continue_allowed=continue_allowed,
    )
    if not heuristic:
        return False

    messages = [
        {
            "role": "system",
            "content": (
                "Classify whether Tater should continue internally after a final response head.\n"
                "Return strict JSON only with this exact shape: {\"auto_continue\": true} or {\"auto_continue\": false}.\n\n"
                "Mark true only when the assistant reply clearly stopped before doing work it promised to do next.\n"
                "Mark false when the reply asks the user a direct question, invites a spoken/chat response, reports completed work, "
                "gives a final answer, says it cannot proceed, or needs user input.\n"
                "For voice-like platforms, user follow-up questions must stay false so the mic/reply flow can reopen first.\n"
                "This check is only for final text produced by the Chat head or Hermes head."
            ),
        },
        {
            "role": "user",
            "content": json.dumps(
                {
                    "platform": platform,
                    "head": str(head or "").strip().lower(),
                    "user_request": _short_text(user_text, limit=900),
                    "assistant_reply": _short_text(final_text, limit=1200),
                    "heuristic_guess": bool(heuristic),
                },
                ensure_ascii=False,
            ),
        },
    ]
    try:
        resp = await llm_structured_chat(
            llm_client,
            messages=messages,
            native_system_prompt=(
                "Classify whether Tater should continue internally after the supplied final response. Continue only when "
                "the assistant clearly stopped before doing work it promised to do next. Do not continue when it asks the "
                "user a question, invites a spoken or chat response, reports completed work, gives a final answer, cannot "
                "proceed, or needs user input. Voice-platform follow-up questions must remain false so reply flow can reopen."
            ),
            schema={
                "type": "object",
                "properties": {"auto_continue": {"type": "boolean"}},
                "required": ["auto_continue"],
                "additionalProperties": False,
            },
            function_name="submit_auto_continue_decision",
            temperature=0,
            max_tokens=40,
            activity="chat",
            cache_namespace="hydra:hermes:continuation-check",
        )
        content = _coerce_text(((resp or {}).get("message") or {}).get("content", ""))
        parsed = _first_json_object(content)
        if isinstance(parsed, dict) and isinstance(parsed.get("auto_continue"), bool):
            return bool(parsed.get("auto_continue"))
    except Exception:
        pass

    return heuristic


def _tool_failure_result_reason(tool_result: Optional[Dict[str, Any]]) -> str:
    if not isinstance(tool_result, dict):
        return ""
    if bool(tool_result.get("ok")):
        return ""
    code = ""
    data = tool_result.get("data")
    if isinstance(data, dict):
        err = data.get("error")
        if isinstance(err, dict):
            code = str(err.get("code") or "").strip().lower()
    if code:
        return f"tool_failed:{code}"
    return "tool_failed"


def _tool_failure_checker_reason(tool_result: Optional[Dict[str, Any]]) -> str:
    return _tool_failure_result_reason(tool_result)


def _select_final_answer_text(
    *,
    checker_decision: Optional[Dict[str, Any]],
    draft_response: str,
    user_text: str,
    tool_result: Optional[Dict[str, Any]],
) -> str:
    checker_text = str(((checker_decision or {}).get("text")) or "").strip()
    draft = str(draft_response or "").strip()
    candidate = checker_text or draft or DEFAULT_CLARIFICATION

    if (
        checker_text
        and draft
        and isinstance(tool_result, dict)
        and bool(tool_result.get("ok"))
        and not _is_low_information_text(draft)
    ):
        if checker_text == DEFAULT_CLARIFICATION:
            return draft

    return candidate


_HERMES_BINARY_PAYLOAD_KEYS = {
    "bytes",
    "byte_data",
    "data_b64",
    "base64",
    "b64",
    "blob",
    "blob_data",
    "raw",
    "raw_data",
}
_HERMES_MEDIA_TYPES = {"image", "audio", "video", "file"}


def _hermes_safe_json_value(value: Any, *, depth: int = 0) -> Any:
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            size = len(value)
        except Exception:
            size = None
        out: Dict[str, Any] = {"omitted": "binary_media"}
        if size is not None:
            out["size"] = size
        return out
    if isinstance(value, str):
        limit = 1600 if depth <= 2 else 700
        return _short_text(value, limit=limit)
    if depth >= 6:
        return _short_text(value, limit=240)
    if isinstance(value, dict):
        media_type = str(value.get("type") or "").strip().lower()
        if media_type in _HERMES_MEDIA_TYPES:
            compact: Dict[str, Any] = {}
            for key in ("type", "name", "filename", "mimetype", "size", "url", "uri", "path", "artifact_id", "id", "sha256"):
                if key in value:
                    compact[key] = _hermes_safe_json_value(value.get(key), depth=depth + 1)
            if "size" not in compact:
                raw_bytes = value.get("bytes")
                if isinstance(raw_bytes, (bytes, bytearray, memoryview)):
                    compact["size"] = len(raw_bytes)
            return compact

        out: Dict[str, Any] = {}
        for raw_key, raw_item in value.items():
            key = str(raw_key)
            key_norm = key.strip().lower()
            if (
                key_norm in _HERMES_BINARY_PAYLOAD_KEYS
                or key_norm.endswith("_bytes")
                or key_norm.endswith("_b64")
                or "base64" in key_norm
            ):
                marker: Dict[str, Any] = {"omitted": "binary_or_large_media"}
                if isinstance(raw_item, (bytes, bytearray, memoryview)):
                    marker["size"] = len(raw_item)
                out[key] = marker
                continue
            out[key] = _hermes_safe_json_value(raw_item, depth=depth + 1)
        return out
    if isinstance(value, (list, tuple, set)):
        items = list(value)
        limit = 12 if depth <= 2 else 6
        compact_items = [_hermes_safe_json_value(item, depth=depth + 1) for item in items[:limit]]
        if len(items) > limit:
            compact_items.append({"omitted_items": len(items) - limit})
        return compact_items
    return _short_text(value, limit=500)


def _hermes_safe_tool_payload(payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not isinstance(payload, dict) or not payload:
        return {}
    try:
        normalized = normalize_verba_result(payload)
        safe_payload = result_for_llm(normalized)
        raw_artifacts = payload.get("artifacts") if isinstance(payload.get("artifacts"), list) else []
        safe_artifacts = safe_payload.get("artifacts") if isinstance(safe_payload.get("artifacts"), list) else []
        if raw_artifacts and safe_artifacts:
            for idx, item in enumerate(safe_artifacts):
                if not isinstance(item, dict) or item.get("size") is not None:
                    continue
                raw_item = raw_artifacts[idx] if idx < len(raw_artifacts) and isinstance(raw_artifacts[idx], dict) else {}
                raw_bytes = raw_item.get("bytes") if isinstance(raw_item, dict) else None
                if isinstance(raw_bytes, (bytes, bytearray, memoryview)):
                    item["size"] = len(raw_bytes)
    except Exception:
        safe_payload = dict(payload)
    safe_value = _hermes_safe_json_value(safe_payload)
    return safe_value if isinstance(safe_value, dict) else {}


async def _synthesize_completed_steps_answer(
    *,
    llm_client: Any,
    platform: str,
    user_text: str,
    goal: str,
    completed_steps: List[Dict[str, str]],
    draft_response: str,
    platform_preamble: str,
    max_tokens: Optional[int],
) -> str:
    if not completed_steps:
        return ""

    findings: List[Dict[str, str]] = []
    for step in completed_steps[:8]:
        if not isinstance(step, dict):
            continue
        request_text = " ".join(str(step.get("request") or "").split()).strip()
        summary_text = " ".join(str(step.get("summary") or "").split()).strip()
        if not summary_text:
            continue
        findings.append(
            {
                "request": request_text,
                "summary": summary_text,
            }
        )
    if not findings:
        return ""

    payload = {
        "user_request": str(user_text or "").strip(),
        "goal": str(goal or "").strip(),
        "findings": findings,
        "draft_response": str(draft_response or "").strip(),
    }
    messages: List[Dict[str, Any]] = [
        {
            "role": "system",
            "content": prompts.hermes_synthesis_system_prompt(),
        },
        {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
    ]
    messages = _with_platform_preamble(messages, platform_preamble=platform_preamble)
    try:
        resp = await llm_client.chat(
            messages=messages,
            temperature=0.2,
            activity="chat",
            cache_namespace="hydra:hermes:synthesis",
            **_chat_with_optional_max_tokens_kwargs(
                max_tokens=max_tokens,
                minimum=220,
                fallback=700,
            ),
        )
    except Exception:
        return ""

    text = _coerce_text((resp.get("message", {}) or {}).get("content", "")).strip()
    if not text:
        return ""
    if looks_like_tool_markup(text) or parse_function_json(text):
        return ""
    return text


async def _run_hermes_final_render(
    *,
    llm_client: Any,
    platform: str,
    user_text: str,
    goal: str,
    mode: str,
    instruction: str,
    base_text: str,
    completed_steps: List[Dict[str, str]],
    full_tool_results: List[Dict[str, Any]],
    recent_history: List[Dict[str, Any]],
    core_context_message: str,
    platform_preamble: str,
    max_tokens: Optional[int],
    debug_out: Optional[Dict[str, Any]] = None,
    stream_callback: Optional[Callable[[str], Any]] = None,
) -> str:
    del full_tool_results, recent_history
    render_mode = _HERMES_RENDER_MODE_ALIASES.get(str(mode or "").strip().lower(), "direct")
    if render_mode not in {"direct", "summarize", "rewrite"}:
        render_mode = "direct"
    first, last = get_tater_name()
    personality = (get_tater_personality() or "").strip()

    findings: List[Dict[str, str]] = []
    for step in completed_steps[:8]:
        if not isinstance(step, dict):
            continue
        request_text = _short_text(step.get("request"), limit=200)
        summary_text = _short_text(step.get("summary"), limit=220)
        if not summary_text:
            continue
        findings.append(
            {
                "request": request_text,
                "summary": summary_text,
            }
        )
    payload: Dict[str, Any] = {
        "user_request": _short_text(user_text, limit=320),
        "base_text": _short_text(base_text, limit=2200),
        "findings": findings,
    }
    goal_text = _short_text(goal, limit=260)
    instruction_text = _short_text(instruction, limit=320)
    if goal_text:
        payload["goal"] = goal_text
    if render_mode != "direct":
        payload["mode"] = render_mode
    if instruction_text:
        payload["instruction"] = instruction_text
    messages: List[Dict[str, Any]] = [
        {
            "role": "system",
            "content": prompts.hermes_final_render_system_prompt(
                first_name=first,
                last_name=last,
                personality=personality,
                platform=platform,
                ascii_only_platforms=ASCII_ONLY_PLATFORMS,
            ),
        },
    ]
    if core_context_message:
        messages.append({"role": "system", "content": core_context_message})
    messages.append({"role": "system", "content": _current_datetime_context_message()})
    messages.append({"role": "user", "content": json.dumps(payload, ensure_ascii=False, default=str)})
    messages = _with_platform_preamble(messages, platform_preamble=platform_preamble)
    if isinstance(debug_out, dict):
        prompt_chars = sum(len(str((msg or {}).get("content") or "")) for msg in messages if isinstance(msg, dict))
        debug_out.update(
            {
                "message_count": len(messages),
                "prompt_chars": int(max(0, prompt_chars)),
                "payload_chars": len(json.dumps(payload, ensure_ascii=False, default=str)),
                "findings_count": len(findings),
            }
        )
    try:
        resp = await llm_client.chat(
            messages=messages,
            temperature=0.2,
            activity="chat",
            cache_namespace="hydra:hermes:final",
            stream_callback=stream_callback,
            **_chat_with_optional_max_tokens_kwargs(
                max_tokens=max_tokens,
                minimum=120,
                fallback=420,
            ),
        )
    except Exception:
        return str(base_text or "").strip()

    _populate_llm_reasoning_debug(debug_out, response=resp)
    text = _coerce_text((resp.get("message", {}) or {}).get("content", "")).strip()
    if not text:
        return str(base_text or "").strip()
    if looks_like_tool_markup(text) or parse_function_json(text):
        return str(base_text or "").strip()
    return text


def _turn_completion_fragment(*, request_text: str, summary_text: str) -> str:
    request = _short_text(" ".join(str(request_text or "").split()), limit=140)
    summary = _short_text(" ".join(str(summary_text or "").split()), limit=140)
    if summary:
        request_norm = request.rstrip(".!?").strip().lower()
        summary_norm = summary.rstrip(".!?").strip().lower()
        if request_norm and summary_norm and request_norm != summary_norm:
            if request_norm not in summary_norm and summary_norm not in request_norm:
                return f"{request} ({summary})" if request else summary
        return summary
    return request


async def _tool_start_progress(
    *,
    llm_client: Any,
    platform: str,
    tool_call: Optional[Dict[str, Any]],
    round_request_text: str,
    current_plan_step: Optional[Dict[str, str]],
    completed_steps_count: int,
    total_plan_steps: int,
    target_context: Optional[Dict[str, Any]] = None,
    platform_preamble: str = "",
    max_tokens: Optional[int] = 56,
) -> tuple[str, Dict[str, Any]]:
    tool_name = _canonical_tool_name(str((tool_call or {}).get("function") or "").strip()) or "tool"
    instruction_source = (
        str((current_plan_step or {}).get("nl") or "").strip()
        if isinstance(current_plan_step, dict)
        else ""
    )
    instruction = _short_text(" ".join(str(instruction_source or round_request_text or "").split()), limit=200)
    instruction = instruction.lstrip()
    if instruction.lower().startswith("to "):
        instruction = instruction[3:].lstrip()
    instruction = instruction.rstrip(".!?")

    argument_preview: Dict[str, Any] = {}
    raw_arguments = (tool_call or {}).get("arguments")
    if isinstance(raw_arguments, dict):
        for raw_key, raw_value in raw_arguments.items():
            key = str(raw_key or "").strip()
            lowered_key = key.lower()
            if not key or lowered_key == "origin" or any(
                secret_part in lowered_key
                for secret_part in ("password", "secret", "token", "api_key", "apikey", "credential", "cookie", "authorization")
            ):
                continue
            if isinstance(raw_value, (str, int, float, bool)):
                preview_value = _short_text(raw_value, limit=120)
            elif isinstance(raw_value, list) and raw_value:
                preview_value = _short_text(", ".join(str(item) for item in raw_value[:3]), limit=120)
            else:
                preview_value = ""
            if preview_value:
                argument_preview[key] = preview_value
            if len(argument_preview) >= 6:
                break

    compact_target_context: Dict[str, str] = {}
    if isinstance(target_context, dict):
        for key in ("device", "room", "area"):
            value = _short_text(target_context.get(key), limit=80)
            if value:
                compact_target_context[key] = value

    step_total = max(0, int(total_plan_steps or 0))
    step_index = 0
    if step_total > 0:
        step_index = min(step_total, max(1, int(completed_steps_count or 0) + 1))

    stage = ""
    if step_total > 1:
        if step_index <= 1:
            stage = "first"
        elif step_index >= step_total:
            stage = "final"
        else:
            stage = "next"

    progress_prompt_payload: Dict[str, Any] = {
        "tool": tool_name,
        "instruction": instruction or round_request_text or "",
        "arguments": argument_preview or None,
        "target_context": compact_target_context or None,
        "step_index": step_index if step_index > 0 else None,
        "step_total": step_total if step_total > 0 else None,
        "stage": stage or None,
        "execution_phase": "before_tool_execution_no_results_available",
    }
    progress_messages: List[Dict[str, Any]] = [
        {
            "role": "system",
            "content": prompts.tool_start_progress_system_prompt(),
        },
        {
            "role": "user",
            "content": json.dumps(progress_prompt_payload, ensure_ascii=False),
        },
    ]
    progress_messages = _with_platform_preamble(
        progress_messages,
        platform_preamble=platform_preamble,
    )
    text = ""
    try:
        progress_resp = await llm_client.chat(
            messages=progress_messages,
            temperature=0.1,
            activity="execution",
            cache_namespace="hydra:progress",
            **_chat_with_optional_max_tokens_kwargs(
                max_tokens=max_tokens,
                minimum=56,
                fallback=56,
            ),
        )
        text = _coerce_text((progress_resp.get("message", {}) or {}).get("content", "")).strip()
    except Exception:
        text = ""
    text = _short_text(" ".join(str(text or "").split()), limit=220)
    if looks_like_tool_markup(text) or parse_function_json(text) is not None:
        text = ""
    if platform in ASCII_ONLY_PLATFORMS:
        text = text.encode("ascii", "ignore").decode().strip()
    if not text:
        text = "I'm working on that now."

    payload: Dict[str, Any] = {
        "phase": "tool_start",
        "tool": tool_name,
        "text": text,
        "source": "llm",
    }
    step_id = _short_text((current_plan_step or {}).get("id"), limit=24)
    if step_id:
        payload["step_id"] = step_id
    if instruction:
        payload["instruction"] = instruction
    if step_index > 0 and step_total > 0:
        payload["step_index"] = step_index
        payload["step_total"] = step_total
    return text, payload


def _multi_step_turn_draft(
    *,
    completed_steps: List[Dict[str, str]],
    fallback_draft: str,
) -> str:
    if len(completed_steps) <= 1:
        return str(fallback_draft or "").strip()

    lines: List[str] = []
    seen: set[tuple[str, str]] = set()
    for step in completed_steps[:6]:
        if not isinstance(step, dict):
            continue
        request = " ".join(str(step.get("request") or "").split()).strip()
        summary = " ".join(str(step.get("summary") or "").split()).strip()
        if not summary:
            continue
        req_key = request.rstrip(".!?").strip().lower()
        sum_key = summary.rstrip(".!?").strip().lower()
        dedupe_key = (req_key, sum_key)
        if not sum_key or dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        if request:
            request_norm = req_key
            summary_norm = sum_key
            if (
                request_norm
                and summary_norm
                and request_norm != summary_norm
                and request_norm not in summary_norm
                and summary_norm not in request_norm
            ):
                lines.append(f"- {request}: {summary.rstrip('.!?')}.")
                continue
        lines.append(f"- {summary.rstrip('.!?')}.")

    if not lines:
        return str(fallback_draft or "").strip()

    body = "\n".join(lines)
    if len(lines) == 1:
        return lines[0].lstrip("- ").strip()
    return "Here is what I found:\n" + body


def _artifact_name_from_path(path: Any) -> str:
    raw = str(path or "").strip().replace("\\", "/")
    if not raw:
        return ""
    return raw.rsplit("/", 1)[-1].strip()


def _artifact_type_from_mimetype(mimetype: Any) -> str:
    mime = str(mimetype or "").strip().lower()
    if mime.startswith("image/"):
        return "image"
    if mime.startswith("audio/"):
        return "audio"
    if mime.startswith("video/"):
        return "video"
    return "file"


def _normalize_turn_artifact(payload: Any, *, default_source: str = "") -> Optional[Dict[str, Any]]:
    if not isinstance(payload, dict):
        return None

    path = str(payload.get("path") or "").strip()
    blob_key = str(payload.get("blob_key") or "").strip()
    file_id = str(payload.get("file_id") or payload.get("id") or "").strip()
    url = str(payload.get("url") or "").strip()
    if not any((path, blob_key, file_id, url)):
        return None

    name = str(payload.get("name") or "").strip() or _artifact_name_from_path(path) or "file.bin"
    mimetype_value = str(payload.get("mimetype") or "").strip().lower()
    if not mimetype_value:
        guessed = str(mimetypes.guess_type(name or path)[0] or "").strip().lower()
        mimetype_value = guessed or "application/octet-stream"

    artifact_type = str(payload.get("type") or "").strip().lower()
    if artifact_type not in {"image", "audio", "video", "file"}:
        artifact_type = _artifact_type_from_mimetype(mimetype_value)

    out: Dict[str, Any] = {
        "artifact_id": str(payload.get("artifact_id") or "").strip(),
        "type": artifact_type,
        "name": name,
        "mimetype": mimetype_value,
        "source": str(payload.get("source") or default_source or "artifact").strip() or "artifact",
    }
    for key, value in (("path", path), ("blob_key", blob_key), ("file_id", file_id), ("url", url)):
        if value:
            out[key] = value
    try:
        size_value = int(payload.get("size"))
    except Exception:
        size_value = -1
    if size_value >= 0:
        out["size"] = size_value
    return out


def _turn_artifact_key(item: Dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        str(item.get("type") or "").strip().lower(),
        str(item.get("path") or "").strip(),
        str(item.get("blob_key") or "").strip(),
        str(item.get("file_id") or "").strip(),
        str(item.get("url") or "").strip(),
    )


def _merge_turn_artifacts(
    existing: List[Dict[str, Any]],
    incoming: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    merged: List[Dict[str, Any]] = []
    seen = set()
    used_ids = set()
    next_index = 1

    for raw_item in list(existing or []) + list(incoming or []):
        item = _normalize_turn_artifact(raw_item)
        if item is None:
            continue
        dedupe_key = _turn_artifact_key(item)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        artifact_id = str(item.get("artifact_id") or "").strip()
        if artifact_id:
            used_ids.add(artifact_id)
        else:
            while f"a{next_index}" in used_ids:
                next_index += 1
            artifact_id = f"a{next_index}"
            used_ids.add(artifact_id)
            next_index += 1
        item["artifact_id"] = artifact_id
        merged.append(item)
    return merged[:16]


def _turn_artifacts_from_tool_payload(payload: Any) -> List[Dict[str, Any]]:
    if not isinstance(payload, dict) or not bool(payload.get("ok")):
        return []

    tool_name = str(payload.get("tool") or "").strip().lower()
    out: List[Dict[str, Any]] = []

    direct_artifact = payload.get("artifact")
    if isinstance(direct_artifact, dict):
        raw_direct_artifact = dict(direct_artifact)
        raw_direct_artifact.setdefault("source", tool_name)
        out.append(raw_direct_artifact)

    raw_artifacts = payload.get("artifacts")
    if isinstance(raw_artifacts, list):
        for item in raw_artifacts:
            if not isinstance(item, dict):
                continue
            raw_artifact = dict(item)
            raw_artifact.setdefault("source", tool_name)
            out.append(raw_artifact)

    if tool_name in {"download_file", "write_file"}:
        artifact = _normalize_turn_artifact(
            {
                "path": payload.get("path"),
                "name": payload.get("name") or _artifact_name_from_path(payload.get("path")),
                "mimetype": payload.get("content_type"),
                "source": tool_name,
                "size": payload.get("bytes"),
            },
            default_source=tool_name,
        )
        if artifact is not None:
            out.append(artifact)

    if tool_name == "extract_archive":
        extracted = payload.get("extracted")
        if isinstance(extracted, list):
            for item in extracted:
                artifact = _normalize_turn_artifact(
                    {
                        "path": item,
                        "name": _artifact_name_from_path(item),
                        "source": tool_name,
                    },
                    default_source=tool_name,
                )
                if artifact is not None:
                    out.append(artifact)

    return out


def _available_artifacts_prompt(available_artifacts: List[Dict[str, Any]]) -> str:
    if not available_artifacts:
        return ""
    lines = ["Available artifacts for this conversation (current turn + saved conversation files):"]
    for item in available_artifacts[:12]:
        artifact_id = str(item.get("artifact_id") or "").strip()
        artifact_type = str(item.get("type") or "").strip() or "file"
        name = _short_text(item.get("name"), limit=100) or "file"
        source = _short_text(item.get("source"), limit=48)
        path_value = _short_text(item.get("path"), limit=140)
        parts = [artifact_id, artifact_type, name]
        if source:
            parts.append(f"source={source}")
        if path_value:
            parts.append(f"path={path_value}")
        lines.append("- " + " | ".join([part for part in parts if part]))
    lines.append("Use the exact artifact_id or exact path from this list when a tool needs a file or image. Never invent artifact ids.")
    return "\n".join(lines)


def _available_artifacts_payload(available_artifacts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for item in available_artifacts[:12]:
        if not isinstance(item, dict):
            continue
        compact: Dict[str, Any] = {
            "artifact_id": str(item.get("artifact_id") or "").strip(),
            "type": str(item.get("type") or "").strip(),
            "name": str(item.get("name") or "").strip(),
        }
        for key in ("mimetype", "source", "path", "size"):
            if item.get(key) not in (None, ""):
                compact[key] = item.get(key)
        out.append(compact)
    return out


def _image_like_artifact(item: Dict[str, Any]) -> bool:
    if not isinstance(item, dict):
        return False
    artifact_type = str(item.get("type") or "").strip().lower()
    if artifact_type == "image":
        return True
    mimetype = str(item.get("mimetype") or "").strip().lower()
    return mimetype.startswith("image/")


def _select_image_artifact_for_call(
    *,
    available_artifacts: List[Dict[str, Any]],
    hinted_value: str = "",
) -> Optional[Dict[str, Any]]:
    if not isinstance(available_artifacts, list) or not available_artifacts:
        return None

    candidates = [dict(item) for item in available_artifacts if _image_like_artifact(item)]
    if not candidates:
        return None

    hinted = str(hinted_value or "").strip().lower()
    if hinted:
        for item in candidates:
            artifact_id = str(item.get("artifact_id") or "").strip().lower()
            name = str(item.get("name") or "").strip().lower()
            if hinted == artifact_id or hinted == name:
                return item
            if name and hinted in name:
                return item

    if len(candidates) == 1:
        return candidates[0]
    return candidates[0]


def _autofix_image_describe_tool_call(
    tool_call: Optional[Dict[str, Any]],
    available_artifacts: List[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    if not isinstance(tool_call, dict):
        return tool_call
    func = str(tool_call.get("function") or "").strip().lower()
    if func not in {"image_describe", "audio_analyze", "video_analyze"}:
        return tool_call

    args = dict(tool_call.get("arguments") or {}) if isinstance(tool_call.get("arguments"), dict) else {}
    explicit_refs = any(
        str(args.get(key) or "").strip()
        for key in ("url", "path", "blob_key", "file_id")
    )
    if explicit_refs:
        return tool_call

    artifact_id = str(args.get("artifact_id") or "").strip()
    if artifact_id:
        for item in available_artifacts or []:
            if str(item.get("artifact_id") or "").strip() == artifact_id:
                return tool_call

    if func == "image_describe":
        selected = _select_image_artifact_for_call(
            available_artifacts=available_artifacts,
            hinted_value=artifact_id,
        )
    else:
        media_prefix = "audio/" if func == "audio_analyze" else "video/"
        candidates = [
            dict(item)
            for item in (available_artifacts or [])
            if str((item or {}).get("mimetype") or "").strip().lower().startswith(media_prefix)
        ]
        selected = candidates[0] if candidates else None
    if not isinstance(selected, dict):
        return tool_call

    selected_id = str(selected.get("artifact_id") or "").strip()
    if not selected_id:
        return tool_call

    args["artifact_id"] = selected_id
    return {"function": str(tool_call.get("function") or ""), "arguments": args}


_RESULT_MEMORY_LIST_KEYS = (
    "results",
    "items",
    "entries",
    "matches",
    "links",
    "rows",
    "candidates",
    "files",
    "options",
    "values",
)
_RESULT_MEMORY_TITLE_KEYS = ("title", "name", "label", "display_name", "filename")
_RESULT_MEMORY_LOCATOR_KEYS = ("magnet", "url", "link", "href", "uri", "path", "id")
_RESULT_MEMORY_PREVIEW_KEYS = ("snippet", "summary", "description", "text", "message", "content")


def _first_non_empty_text(mapping: Dict[str, Any], keys: tuple[str, ...], *, limit: int = 0) -> str:
    for key in keys:
        text = _short_text(mapping.get(key), limit=limit or 260)
        if text:
            return text
    return ""


def _normalize_result_memory_item(raw_item: Any, *, rank: int) -> Optional[Dict[str, str]]:
    if isinstance(raw_item, dict):
        title = _first_non_empty_text(raw_item, _RESULT_MEMORY_TITLE_KEYS, limit=140)
        locator = _first_non_empty_text(raw_item, _RESULT_MEMORY_LOCATOR_KEYS, limit=260)
        preview = _first_non_empty_text(raw_item, _RESULT_MEMORY_PREVIEW_KEYS, limit=180)
    elif isinstance(raw_item, str):
        title = ""
        locator = ""
        preview = _short_text(raw_item, limit=180)
    else:
        title = ""
        locator = ""
        preview = _short_text(raw_item, limit=180)

    if not any((title, locator, preview)):
        return None
    item_ref = f"#{max(1, int(rank or 1))}"
    out: Dict[str, str] = {"item_ref": item_ref}
    if title:
        out["title"] = title
    if locator:
        out["locator"] = locator
    if preview and preview != title:
        out["preview"] = preview
    if len(out) <= 1:
        return None
    return out


def _extract_result_memory_items(payload: Optional[Dict[str, Any]], *, max_items: int = 8) -> List[Dict[str, str]]:
    source = payload if isinstance(payload, dict) else {}
    max_items = max(1, int(max_items or 8))

    candidates: List[List[Any]] = []
    for key in _RESULT_MEMORY_LIST_KEYS:
        value = source.get(key)
        if isinstance(value, list) and value:
            candidates.append(value)
    data_blob = source.get("data")
    if isinstance(data_blob, dict):
        for key in _RESULT_MEMORY_LIST_KEYS:
            value = data_blob.get(key)
            if isinstance(value, list) and value:
                candidates.append(value)

    best: List[Dict[str, str]] = []
    for sequence in candidates:
        parsed: List[Dict[str, str]] = []
        for idx, raw_item in enumerate(sequence, start=1):
            normalized = _normalize_result_memory_item(raw_item, rank=idx)
            if normalized is None:
                continue
            parsed.append(normalized)
            if len(parsed) >= max_items:
                break
        if len(parsed) > len(best):
            best = parsed
        if len(best) >= max_items:
            break
    if best:
        return best[:max_items]

    text_lines: List[str] = []
    for key in ("summary_for_user", "summary", "answer", "message", "text", "content", "description"):
        value = source.get(key)
        if isinstance(value, str) and value.strip():
            text_lines.extend([line.strip() for line in value.splitlines() if line.strip()])
    if isinstance(data_blob, dict):
        for key in ("summary", "message", "text", "content", "description"):
            value = data_blob.get(key)
            if isinstance(value, str) and value.strip():
                text_lines.extend([line.strip() for line in value.splitlines() if line.strip()])

    out: List[Dict[str, str]] = []
    for idx, line in enumerate(text_lines, start=1):
        normalized = _normalize_result_memory_item(line, rank=idx)
        if normalized is None:
            continue
        out.append(normalized)
        if len(out) >= max_items:
            break
    return out


def _result_memory_prompt(result_memory: List[Dict[str, Any]]) -> str:
    if not result_memory:
        return ""
    lines = ["Remembered tool result sets (conversation memory for follow-up references):"]
    for entry in result_memory[:4]:
        if not isinstance(entry, dict):
            continue
        result_set_id = _short_text(entry.get("result_set_id"), limit=18) or "rs?"
        tool_name = _short_text(entry.get("tool"), limit=50) or "tool"
        query = _short_text(entry.get("query"), limit=140)
        summary = _short_text(entry.get("summary"), limit=140)
        header = [f"result_set_id={result_set_id}", f"tool={tool_name}"]
        if query:
            header.append(f"query={query}")
        elif summary:
            header.append(f"summary={summary}")
        lines.append("- " + " | ".join(header))
        items = entry.get("items") if isinstance(entry.get("items"), list) else []
        for item in items[:6]:
            if not isinstance(item, dict):
                continue
            item_ref = _short_text(item.get("item_ref"), limit=12) or "?"
            title = _short_text(item.get("title") or item.get("preview"), limit=120) or "(no title)"
            locator = _short_text(item.get("locator"), limit=220)
            if locator:
                lines.append(f"  - {item_ref}: {title} -> {locator}")
            else:
                lines.append(f"  - {item_ref}: {title}")
    lines.append("Use this memory when the user references previous results/items/links. Prefer the most recent relevant result set.")
    return "\n".join(lines)


def _thanatos_previous_step_payloads_prompt(previous_payloads: List[Dict[str, Any]]) -> str:
    if not isinstance(previous_payloads, list) or not previous_payloads:
        return ""
    lines = ["Tool results so far this turn (compact payloads, execution order):"]
    kept = 0
    for idx, payload in enumerate(previous_payloads, start=1):
        if not isinstance(payload, dict) or not payload:
            continue
        safe_payload = _hermes_safe_tool_payload(payload)
        try:
            payload_json = json.dumps(safe_payload, ensure_ascii=False, default=str)
        except Exception:
            payload_json = "{}"
        if payload_json in {"{}", "null"}:
            continue
        lines.append(f"Result {idx} compact payload JSON:\n{payload_json}")
        kept += 1
    if kept == 0:
        return ""
    lines.append(
        "Use this info if needed for the current step, especially when you need exact links, ids, URIs, or other values."
    )
    return "\n".join(lines)


def _next_result_set_id(result_memory: List[Dict[str, Any]]) -> str:
    highest = 0
    for entry in result_memory:
        if not isinstance(entry, dict):
            continue
        token = str(entry.get("result_set_id") or "").strip().lower()
        if not token.startswith("rs"):
            continue
        suffix = token[2:]
        if suffix.isdigit():
            highest = max(highest, int(suffix))
    return f"rs{highest + 1}"


def _result_memory_signature(entry: Dict[str, Any]) -> str:
    if not isinstance(entry, dict):
        return ""
    parts = [
        str(entry.get("tool") or "").strip().lower(),
        str(entry.get("query") or "").strip().lower(),
    ]
    items = entry.get("items") if isinstance(entry.get("items"), list) else []
    for item in items[:3]:
        if not isinstance(item, dict):
            continue
        locator = str(item.get("locator") or "").strip().lower()
        title = str(item.get("title") or item.get("preview") or "").strip().lower()
        if locator:
            parts.append(locator)
        elif title:
            parts.append(title)
    return "|".join([part for part in parts if part])


def _remember_tool_result_in_agent_state(
    *,
    agent_state: Optional[Dict[str, Any]],
    tool_call: Optional[Dict[str, Any]],
    raw_payload: Optional[Dict[str, Any]],
    tool_result: Optional[Dict[str, Any]],
    request_text: str,
    fallback_goal: str,
    max_sets: int,
    max_items: int,
) -> Dict[str, Any]:
    source = dict(agent_state) if isinstance(agent_state, dict) else {}
    memory = _state_result_memory(source.get("result_memory"), max_sets=max_sets, max_items=max_items)
    normalized = _normalize_agent_state(source, fallback_goal=fallback_goal or request_text)
    if not memory:
        normalized["result_memory"] = []
    else:
        normalized["result_memory"] = memory

    if not (isinstance(tool_result, dict) and bool(tool_result.get("ok"))):
        return normalized

    payload = raw_payload if isinstance(raw_payload, dict) else {}
    items = _extract_result_memory_items(payload, max_items=max_items)
    summary = _short_text((tool_result or {}).get("summary_for_user"), limit=180)
    if not items and not summary:
        return normalized

    tool_name = _short_text(
        (tool_call or {}).get("function") or payload.get("tool") or "tool",
        limit=64,
    ) or "tool"
    query = _first_non_empty_text(payload, ("query", "q", "request", "prompt", "search_query"), limit=180)
    request = _short_text(request_text, limit=180)
    entry: Dict[str, Any] = {
        "result_set_id": _next_result_set_id(memory),
        "tool": tool_name,
    }
    if query:
        entry["query"] = query
    if request:
        entry["request"] = request
    if summary:
        entry["summary"] = summary
    if items:
        entry["items"] = items

    signature = _result_memory_signature(entry)
    merged_memory: List[Dict[str, Any]] = [entry]
    for existing in memory:
        if not isinstance(existing, dict):
            continue
        if signature and _result_memory_signature(existing) == signature:
            continue
        merged_memory.append(existing)
    normalized["result_memory"] = _state_result_memory(
        merged_memory[:max_sets],
        max_sets=max_sets,
        max_items=max_items,
    )
    return _normalize_agent_state(
        normalized,
        fallback_goal=fallback_goal or request_text or str(normalized.get("goal") or ""),
    )


_BAD_ARGS_FAILURE_CODES = retry_helpers.BAD_ARGS_FAILURE_CODES

_BAD_ARGS_FAILURE_TEXT_MARKERS = retry_helpers.BAD_ARGS_FAILURE_TEXT_MARKERS


def _tool_failure_code_and_text(
    *,
    tool_result: Optional[Dict[str, Any]],
    payload: Optional[Dict[str, Any]],
) -> tuple[str, str]:
    return retry_helpers.tool_failure_code_and_text(
        tool_result=tool_result,
        payload=payload,
    )


def _looks_like_bad_args_plugin_failure(
    *,
    tool_call: Optional[Dict[str, Any]],
    tool_result: Optional[Dict[str, Any]],
    payload: Optional[Dict[str, Any]],
    registry: Dict[str, Any],
) -> tuple[bool, str]:
    return retry_helpers.looks_like_bad_args_plugin_failure(
        tool_call=tool_call,
        tool_result=tool_result,
        payload=payload,
        registry=registry,
        plugin_tool_id_for_call_fn=_plugin_tool_id_for_call,
        bad_args_failure_codes=_BAD_ARGS_FAILURE_CODES,
        bad_args_failure_text_markers=_BAD_ARGS_FAILURE_TEXT_MARKERS,
    )


def _help_arg_names(help_payload: Optional[Dict[str, Any]]) -> List[str]:
    return retry_helpers.help_arg_names(
        help_payload,
        parse_function_json_fn=parse_function_json,
    )


def _constrain_args_from_plugin_help(
    *,
    args: Optional[Dict[str, Any]],
    help_payload: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    return retry_helpers.constrain_args_from_plugin_help(
        args=args,
        help_payload=help_payload,
        help_arg_names_fn=_help_arg_names,
    )


def _build_help_constrained_retry_tool_call(
    *,
    failed_tool_call: Optional[Dict[str, Any]],
    help_payload: Optional[Dict[str, Any]],
    registry: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    return retry_helpers.build_help_constrained_retry_tool_call(
        failed_tool_call=failed_tool_call,
        help_payload=help_payload,
        registry=registry,
        plugin_tool_id_for_call_fn=_plugin_tool_id_for_call,
        constrain_args_from_plugin_help_fn=lambda args, payload: _constrain_args_from_plugin_help(
            args=args,
            help_payload=payload,
        ),
    )


def _build_overwrite_retry_tool_call(
    *,
    tool_call: Optional[Dict[str, Any]],
    payload: Optional[Dict[str, Any]],
    user_text: str,
) -> Optional[Dict[str, Any]]:
    del tool_call, payload, user_text
    return None


def _hash_tool_args(args: Any) -> str:
    return ledger.hash_tool_args(args)


def _compact_tool_ref(tool_call: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    return ledger.compact_tool_ref(
        tool_call,
        hash_tool_args_fn=_hash_tool_args,
    )


def _validation_status_for_ledger(
    *,
    validation_status: Optional[Dict[str, Any]],
    planned_tool: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    return ledger.validation_status_for_ledger(
        validation_status=validation_status,
        planned_tool=planned_tool,
        short_text_fn=_short_text,
    )


def _llm_backend_label(llm_client: Any) -> str:
    return turn_utils.llm_backend_label(
        llm_client,
        short_text_fn=_short_text,
    )


def _origin_preview_for_ledger(origin: Optional[Dict[str, Any]]) -> Dict[str, str]:
    return turn_utils.origin_preview_for_ledger(
        origin,
        short_text_fn=_short_text,
    )


def _normalize_outcome(status: str, checker_reason: str) -> tuple[str, str]:
    return turn_utils.normalize_outcome(
        status,
        checker_reason,
        short_text_fn=_short_text,
    )


def _write_hydra_metrics(
    *,
    redis_client: Any,
    platform: str,
    total_tools_called: int,
    total_repairs: int,
    validation_failures: int,
    tool_failures: int,
) -> None:
    return ledger.write_hydra_metrics(
        redis_client=redis_client,
        platform=platform,
        total_tools_called=total_tools_called,
        total_repairs=total_repairs,
        validation_failures=validation_failures,
        tool_failures=tool_failures,
        normalize_platform_fn=normalize_platform,
    )


def _write_hydra_ledger(
    *,
    redis_client: Any,
    platform: str,
    scope: str,
    turn_id: str,
    llm: str,
    user_message: str,
    planned_tool: Optional[Dict[str, Any]],
    validation_status: Dict[str, Any],
    tool_result: Optional[Dict[str, Any]],
    checker_action: str,
    assistant_response: str = "",
    retry_count: int = 0,
    checker_reason: str = "",
    planner_kind: str = "",
    planner_text_is_tool_candidate: Optional[bool] = None,
    outcome: str = "",
    outcome_reason: str = "",
    planner_ms: int = 0,
    astraeus_route_ms: int = 0,
    thanatos_ms: int = 0,
    progress_ms: int = 0,
    state_update_ms: int = 0,
    state_update_deterministic_count: int = 0,
    state_update_llm_count: int = 0,
    tool_ms: int = 0,
    checker_ms: int = 0,
    hermes_chat_ms: int = 0,
    hermes_final_ms: int = 0,
    total_ms: int = 0,
    hermes_llm: str = "",
    astraeus_debug: Optional[Dict[str, Any]] = None,
    thanatos_debug: Optional[Dict[str, Any]] = None,
    hermes_chat_debug: Optional[Dict[str, Any]] = None,
    hermes_final_debug: Optional[Dict[str, Any]] = None,
    retry_tool: Optional[Dict[str, Any]] = None,
    rounds_used: int = 0,
    tool_calls_used: int = 0,
    agent_state: Optional[Dict[str, Any]] = None,
    origin_preview: Optional[Dict[str, Any]] = None,
    attempted_tool: str = "",
    reasoning_traces: Optional[List[Dict[str, Any]]] = None,
    turn_branch: str = "",
    pending_interaction: Optional[Dict[str, Any]] = None,
) -> None:
    return ledger.write_hydra_ledger(
        redis_client=redis_client,
        platform=platform,
        scope=scope,
        turn_id=turn_id,
        llm=llm,
        user_message=user_message,
        planned_tool=planned_tool,
        validation_status=validation_status,
        tool_result=tool_result,
        checker_action=checker_action,
        assistant_response=assistant_response,
        retry_count=retry_count,
        checker_reason=checker_reason,
        planner_kind=planner_kind,
        planner_text_is_tool_candidate=planner_text_is_tool_candidate,
        outcome=outcome,
        outcome_reason=outcome_reason,
        planner_ms=planner_ms,
        astraeus_route_ms=astraeus_route_ms,
        thanatos_ms=thanatos_ms,
        progress_ms=progress_ms,
        state_update_ms=state_update_ms,
        state_update_deterministic_count=state_update_deterministic_count,
        state_update_llm_count=state_update_llm_count,
        tool_ms=tool_ms,
        checker_ms=checker_ms,
        hermes_chat_ms=hermes_chat_ms,
        hermes_final_ms=hermes_final_ms,
        total_ms=total_ms,
        hermes_llm=hermes_llm,
        astraeus_debug=astraeus_debug,
        thanatos_debug=thanatos_debug,
        hermes_chat_debug=hermes_chat_debug,
        hermes_final_debug=hermes_final_debug,
        retry_tool=retry_tool,
        rounds_used=rounds_used,
        tool_calls_used=tool_calls_used,
        agent_state=agent_state,
        origin_preview=origin_preview,
        attempted_tool=attempted_tool,
        reasoning_traces=reasoning_traces,
        turn_branch=turn_branch,
        pending_interaction=pending_interaction,
        compact_tool_ref_fn=_compact_tool_ref,
        validation_status_for_ledger_fn=_validation_status_for_ledger,
        short_text_fn=_short_text,
        compact_agent_state_json_fn=_compact_agent_state_json,
        agent_state_hash_fn=_agent_state_hash,
        configured_max_ledger_items_fn=_configured_max_ledger_items,
        schema_version=HYDRA_LEDGER_SCHEMA_VERSION,
        agent_state_ledger_max_chars=AGENT_STATE_LEDGER_MAX_CHARS,
        allowed_planner_kinds=("tool", "answer", "clarify", "reject", "repaired_tool", "repaired_answer"),
    )


def _is_tool_candidate(text: str) -> bool:
    return toolcall_utils.is_tool_candidate(
        text,
        parse_strict_tool_json_fn=_parse_strict_tool_json,
        parse_function_json_fn=parse_function_json,
        looks_like_tool_markup_fn=looks_like_tool_markup,
        looks_like_invalid_tool_call_text_fn=_looks_like_invalid_tool_call_text,
    )


async def _run_hydra_turn_impl(
    *,
    llm_client: Any,
    llm_clients: Optional[Dict[str, Any]] = None,
    platform: str,
    history_messages: List[Dict[str, Any]],
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]] = None,
    context: Optional[Dict[str, Any]] = None,
    user_text: str,
    scope: str,
    task_id: Optional[str] = None,
    active_job_id: str = "",
    origin: Optional[Dict[str, Any]] = None,
    wait_callback: Optional[Callable[..., Any]] = None,
    response_callback: Optional[Callable[[str], Any]] = None,
    admin_guard: Optional[Callable[[str], Optional[Dict[str, Any]]]] = None,
    redis_client: Any = None,
    max_rounds: Optional[int] = None,
    max_tool_calls: Optional[int] = None,
    platform_preamble: str = "",
    tool_platform_preamble: Optional[str] = None,
) -> Dict[str, Any]:
    r = redis_client or default_redis
    platform = normalize_platform(platform)
    origin_payload = dict(origin) if isinstance(origin, dict) else {}
    try:
        from tater.identity import people as people_identity

        people_identity.apply_resolution_to_origin(
            platform=platform,
            origin=origin_payload,
            redis_client=r,
        )
    except Exception:
        pass
    scope = _resolve_hydra_scope(platform, scope, origin_payload)
    input_artifacts = origin_payload.get("input_artifacts") if isinstance(origin_payload.get("input_artifacts"), list) else []
    if input_artifacts:
        try:
            save_conversation_artifacts(
                r,
                platform=platform,
                scope=scope,
                artifacts=input_artifacts,
            )
        except Exception:
            pass
    try:
        stored_conversation_artifacts = load_conversation_artifacts(
            r,
            platform=platform,
            scope=scope,
            limit=16,
        )
    except Exception:
        stored_conversation_artifacts = []
    turn_available_artifacts = _merge_turn_artifacts(
        stored_conversation_artifacts,
        input_artifacts,
    )
    if turn_available_artifacts:
        origin_payload["available_artifacts"] = [dict(item) for item in turn_available_artifacts]
    platform_preamble = _sanitize_platform_preamble(platform, platform_preamble)
    if tool_platform_preamble is None:
        tool_platform_preamble = platform_preamble
    else:
        tool_platform_preamble = _sanitize_platform_preamble(platform, tool_platform_preamble)
    origin_preview = _origin_preview_for_ledger(origin_payload)
    user_text = str(user_text or "")
    effective_max_rounds, effective_max_tool_calls = resolve_agent_limits(
        redis_client=r,
        max_rounds=max_rounds,
        max_tool_calls=max_tool_calls,
    )
    result_memory_max_sets = _configured_result_memory_max_sets(r)
    result_memory_max_items = _configured_result_memory_max_items(r)
    chat_history_max_items = _configured_chat_history_max_items(r)
    astraeus_plan_review_enabled = _configured_astraeus_plan_review_enabled(r)
    auto_continue_incomplete_final_enabled = _configured_auto_continue_incomplete_final_enabled(r)
    decision_router_config = _configured_decision_router(r)
    turn_started_at = time.perf_counter()
    astraeus_ms_total = 0.0
    astraeus_route_ms_total = 0.0
    thanatos_ms_total = 0.0
    progress_ms_total = 0.0
    state_update_ms_total = 0.0
    state_update_deterministic_count = 0
    state_update_llm_count = 0
    tool_ms_total = 0.0
    hermes_chat_ms_total = 0.0
    hermes_final_ms_total = 0.0
    astraeus_debug: Dict[str, Any] = {}
    thanatos_debug: Dict[str, Any] = {}
    hermes_chat_debug: Dict[str, Any] = {}
    hermes_final_debug: Dict[str, Any] = {}
    repairs_used_count = 0
    validation_failures_count = 0
    tool_failures_count = 0
    turn_id = str(uuid.uuid4())
    role_clients = dict(llm_clients) if isinstance(llm_clients, dict) else {}
    llm_client_ai_calls = role_clients.get("ai_calls") or llm_client
    llm_client_astraeus = role_clients.get("astraeus") or llm_client
    llm_client_thanatos = role_clients.get("thanatos") or llm_client
    llm_client_hermes = role_clients.get("hermes") or llm_client
    llm_client_chat = llm_client_hermes
    llm_label = _llm_backend_label(llm_client_ai_calls)
    hermes_llm_label = _llm_backend_label(llm_client_hermes)

    validation_status: Dict[str, Any] = {
        "status": "skipped",
        "repair_used": False,
        "reason": "no_tool",
        "attempts": 0,
    }
    planned_tool: Optional[Dict[str, Any]] = None
    checker_reason = "complete"
    tool_result_for_checker: Optional[Dict[str, Any]] = None
    raw_tool_payload_out: Optional[Dict[str, Any]] = None
    raw_tool_payload_history: List[Dict[str, Any]] = []
    normalized_checker_result_out: Optional[Dict[str, Any]] = None
    artifacts_out: List[Dict[str, Any]] = []
    rounds_used = 0
    tool_calls_used = 0
    critic_continue_count = 0
    auto_continue_requested = False
    auto_continue_head = ""
    step_failed_source_urls: Dict[str, set[str]] = {}
    step_failed_source_pages: Dict[str, set[str]] = {}
    turn_failed_source_urls: set[str] = set()
    draft_response = ""
    tool_used = False
    planner_kind = "answer"
    turn_branch = "chat"
    planner_text_is_tool_candidate = False
    attempted_tool_for_ledger = ""
    task_name = _task_name_from_text(user_text, fallback="Hydra task")

    history = _compact_history(history_messages)
    history = _dedupe_trailing_current_user(history, user_text)
    hermes_recent_history = _chat_history_window(history, max_items=chat_history_max_items)
    current_user_turn_text = _strip_user_sender_prefix(user_text).strip() or str(user_text or "").strip()
    turn_request_text = current_user_turn_text or str(user_text or "").strip()
    task_name = _task_name_from_text(turn_request_text or user_text, fallback=task_name)
    _set_active_chat_job_task_name(active_job_id, task_name)
    tool_index = _enabled_tool_mini_index(
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        origin=origin_payload,
    )
    tool_capabilities = _compact_tool_capabilities(tool_index)
    chat_capability_context = _chat_capability_context(tool_capabilities)
    astraeus_capability_catalog = _astraeus_capability_catalog(
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        origin=origin_payload,
    )
    available_execution_tool_ids = _enabled_execution_tool_ids(
        platform=platform,
        registry=registry,
        enabled_predicate=enabled_predicate,
        origin=origin_payload,
    )
    pending_interaction = pending_interaction_helpers.load_pending_interaction(
        r,
        platform=platform,
        scope=scope,
        available_tool_ids=available_execution_tool_ids,
    )
    prior_state = None
    memory_context_payload = _memory_context_payload(
        redis_client=r,
        platform=platform,
        scope=scope,
        origin=origin_payload,
        user_text=current_user_turn_text,
        request_text=turn_request_text,
    )
    tool_memory_context_payload = _tool_memory_context_payload(memory_context_payload)
    chat_context_message = _core_system_prompt_message(
        role="chat",
        platform=platform,
        scope=scope,
        origin=origin_payload,
        redis_client=r,
        memory_context_payload=memory_context_payload,
        user_text=current_user_turn_text,
        request_text=turn_request_text,
    )
    chat_context_message = "\n\n".join(
        item for item in (chat_capability_context, chat_context_message) if item
    )
    hermes_context_message = _core_system_prompt_message(
        role="hermes",
        platform=platform,
        scope=scope,
        origin=origin_payload,
        redis_client=r,
        memory_context_payload=memory_context_payload,
        user_text=current_user_turn_text,
        request_text=turn_request_text,
    )
    hermes_context_message = "\n\n".join(
        item for item in (chat_capability_context, hermes_context_message) if item
    )
    queued_retry_tool_for_ledger: Optional[Dict[str, Any]] = None
    structured_plan_queue: List[Dict[str, str]] = []
    structured_plan_total_steps = 0
    astraeus_mode = "unknown"
    astraeus_relation = "standalone"
    astraeus_question = ""
    next_pending_interaction: Optional[Dict[str, Any]] = None
    astraeus_topic = _short_text(turn_request_text or current_user_turn_text, limit=90) or "request"
    astraeus_goal = _short_text(turn_request_text or current_user_turn_text, limit=220) or "Fulfill the user request."
    astraeus_topic_shift = False
    completed_tool_steps: List[Dict[str, str]] = []
    astraeus_operating_mode = "full"
    decision_mode = str(decision_router_config.get("mode") or "off")
    decision_model = str(decision_router_config.get("model") or "")
    continuation_key, previous_action = continuation.begin(
        platform, scope, origin_payload, turn_id, history, tool_capabilities,
    )
    if (decision_mode == "off" or decision_model != decision_bundle.MODEL_ID
            or pending_interaction or input_artifacts):
        continuation_key, previous_action = None, None
    if previous_action and previous_action.tool not in available_execution_tool_ids:
        previous_action = None
    decision_threshold = max(
        0.50,
        min(
            0.99,
            float(decision_router_config.get("confidence") or DEFAULT_HYDRA_DECISION_ROUTER_CONFIDENCE),
        ),
    )
    decision_debug: Dict[str, Any] = {
        "mode": decision_mode,
        "model": decision_model,
        "threshold": decision_threshold,
        "outcome": "disabled" if decision_mode == "off" else "fallback_full",
    }
    if decision_mode != "off" and pending_interaction:
        decision_debug["outcome"] = "pending_interaction_full"
    elif decision_mode != "off" and decision_model:
        try:
            decision_tools = tool_capabilities
            if decision_model == decision_bundle.MODEL_ID and decision_bundle.uses_examples():
                decision_tools = _decision_capabilities(tool_capabilities, registry)
            decision_result = await _run_decision_router(
                model=decision_model,
                current_user_text=current_user_turn_text,
                platform=platform,
                available_tools=decision_tools,
                recent_history=history,
                **({"previous_action": previous_action} if previous_action else {}),
            )
            decision_debug.update(decision_result)
            decision_elapsed_ms = float(decision_result.get("elapsed_ms") or 0.0)
            astraeus_ms_total += decision_elapsed_ms
            proposed = _decision_route_outcome(
                decision_result, threshold=decision_threshold, current_user_text=current_user_turn_text,
                recent_history=history, available_tool_ids=available_execution_tool_ids,
                previous_tool=previous_action.tool if previous_action else "",
            )
            if proposed == "single_tool" and astraeus_plan_review_enabled:
                proposed = "review_full"
            decision_debug["proposed"] = proposed
            decision_debug["outcome"] = "observed_full" if decision_mode == "observe" else proposed
        except Exception as exc:
            decision_debug["outcome"] = "error_full"
            decision_debug["error"] = _short_text(str(exc) or exc.__class__.__name__, limit=500)
    astraeus_debug["decision_router"] = decision_debug

    direct_followup = (decision_debug["outcome"] == "single_tool" and previous_action is not None
                       and decision_debug.get("uses_previous_action") is True)
    execution_history = history
    if direct_followup:
        execution_history = [{"role": "user", "content": _strip_user_sender_prefix(t) or t}
                             for t in previous_action.requests]
    if decision_debug["outcome"] in {"chat", "single_tool"}:
        # The router supplies only a tool ID. Thanatos still builds the native
        # arguments from the original request, with the usual checks and context.
        direct_steps = []
        if decision_debug["outcome"] == "single_tool":
            direct_steps.append({
                "id": "1", "intent": astraeus_goal, "nl": turn_request_text, "tool_hint": decision_debug["tool"],
            })
        astraeus_result = {
            "mode": "execute" if direct_steps else "chat",
            "relation": "modify" if direct_followup else "standalone",
            "topic": astraeus_topic,
            "topic_shift": False,
            "goal": astraeus_goal,
            "question": "",
            "pending_interaction": None,
            "steps": direct_steps,
        }
        astraeus_debug["bypassed"] = True
        astraeus_debug["wall_ms"] = 0
    else:
        try:
            astraeus_started = time.perf_counter()
            astraeus_result = await _run_astraeus_plan(
                llm_client=llm_client_astraeus,
                platform=platform,
                current_user_text=current_user_turn_text,
                turn_request_text=turn_request_text,
                topic_seed=astraeus_topic,
                topic_shift_seed=astraeus_topic_shift,
                history=history,
                prior_state=prior_state,
                pending_interaction=pending_interaction,
                memory_context=tool_memory_context_payload,
                capability_catalog=astraeus_capability_catalog,
                available_tool_ids=available_execution_tool_ids,
                platform_preamble=tool_platform_preamble,
                operating_mode=astraeus_operating_mode,
                debug_out=astraeus_debug,
            )
            astraeus_route_elapsed_ms = (time.perf_counter() - astraeus_started) * 1000.0
            astraeus_debug["wall_ms"] = int(max(0.0, astraeus_route_elapsed_ms))
            astraeus_debug["operating_mode"] = astraeus_operating_mode
            astraeus_ms_total += astraeus_route_elapsed_ms
            astraeus_route_ms_total += astraeus_route_elapsed_ms
        except Exception:
            astraeus_result = {
                "mode": "unknown",
                "relation": "standalone",
                "topic_shift": False,
                "goal": astraeus_goal,
                "question": "",
                "pending_interaction": None,
                "steps": [],
            }
    if isinstance(astraeus_result, dict):
        astraeus_mode = str(astraeus_result.get("mode") or "unknown").strip().lower() or "unknown"
        astraeus_relation = str(astraeus_result.get("relation") or "standalone").strip().lower() or "standalone"
        astraeus_topic = _short_text(astraeus_result.get("topic"), limit=90) or astraeus_topic
        astraeus_goal = _short_text(astraeus_result.get("goal"), limit=220) or astraeus_goal
        astraeus_question = _short_text(astraeus_result.get("question"), limit=320)
        next_pending_interaction = pending_interaction_helpers.normalize_pending_interaction(
            astraeus_result.get("pending_interaction"),
            available_tool_ids=available_execution_tool_ids,
        )
        task_name = _task_name_from_text(astraeus_topic or astraeus_goal, fallback=task_name)
        _set_active_chat_job_task_name(active_job_id, task_name)
        raw_steps = astraeus_result.get("steps")
        if isinstance(raw_steps, list):
            structured_plan_queue = [step for step in raw_steps if isinstance(step, dict)]
    if structured_plan_queue and astraeus_plan_review_enabled:
        plan_review_started = time.perf_counter()
        reviewed_plan = await _review_execution_plan_for_completeness(
            llm_client=llm_client_astraeus,
            platform=platform,
            current_user_text=current_user_turn_text,
            turn_request_text=turn_request_text,
            goal=astraeus_goal or turn_request_text or current_user_turn_text,
            steps=structured_plan_queue,
            capability_catalog=astraeus_capability_catalog,
            available_tool_ids=available_execution_tool_ids,
            platform_preamble=tool_platform_preamble,
        )
        astraeus_ms_total += (time.perf_counter() - plan_review_started) * 1000.0
        if isinstance(reviewed_plan, dict):
            reviewed_goal = _short_text(reviewed_plan.get("goal"), limit=220)
            if reviewed_goal:
                astraeus_goal = reviewed_goal
            reviewed_steps = reviewed_plan.get("steps")
            if isinstance(reviewed_steps, list):
                reviewed_queue = [step for step in reviewed_steps if isinstance(step, dict)]
                if reviewed_queue:
                    structured_plan_queue = reviewed_queue

    planning_timed_out = astraeus_debug.get("planning_issue") == "planning_timeout"
    turn_branch, next_pending_interaction = pending_interaction_helpers.resolve_turn_branch(
        planned_mode=astraeus_mode,
        relation=astraeus_relation,
        has_executable_steps=bool(structured_plan_queue),
        current_interaction=pending_interaction,
        next_interaction=next_pending_interaction,
    )
    if turn_branch == "execute":
        astraeus_mode = "execute"
        pending_interaction_helpers.clear_pending_interaction(r, platform=platform, scope=scope)
    elif turn_branch == "clarify" and isinstance(next_pending_interaction, dict):
        astraeus_mode = "clarify"
        next_pending_interaction = pending_interaction_helpers.save_pending_interaction(
            r,
            platform=platform,
            scope=scope,
            interaction=next_pending_interaction,
            available_tool_ids=available_execution_tool_ids,
            source_turn_id=turn_id,
        )
    elif turn_branch == "reject":
        astraeus_mode = "reject"
        pending_interaction_helpers.clear_pending_interaction(r, platform=platform, scope=scope)
        next_pending_interaction = None
    elif turn_branch == "blocked":
        if planning_timed_out:
            next_pending_interaction = pending_interaction
        else:
            pending_interaction_helpers.clear_pending_interaction(r, platform=platform, scope=scope)
    else:
        turn_branch = "chat"
        if isinstance(pending_interaction, dict):
            pending_interaction_helpers.clear_pending_interaction(r, platform=platform, scope=scope)
        if not (
            isinstance(next_pending_interaction, dict)
            and next_pending_interaction.get("kind") == "action_offer"
        ):
            next_pending_interaction = None

    agent_state: Dict[str, Any] = _initial_agent_state_for_turn_from_topic_signal(
        prior_state=prior_state,
        current_user_text=current_user_turn_text,
        turn_request_text=astraeus_goal or turn_request_text,
        topic_shift_new_topic=astraeus_topic_shift,
    )
    agent_state["goal"] = astraeus_goal
    if turn_branch == "clarify":
        clarification_text = pending_interaction_helpers.clarification_text(
            next_pending_interaction,
            preferred=astraeus_question,
        )
        agent_state["open_questions"] = [clarification_text]
        agent_state["next_step"] = clarification_text
    if not structured_plan_queue:
        agent_state = _clear_state_plan_for_new_turn(
            agent_state=agent_state,
            fallback_goal=astraeus_goal or turn_request_text or user_text,
        )
    structured_plan_total_steps = len(structured_plan_queue)
    if structured_plan_queue:
        agent_state = _sync_agent_state_with_plan_queue(
            agent_state=agent_state,
            plan_queue=structured_plan_queue,
            fallback_goal=astraeus_goal or turn_request_text or user_text,
        )
        _save_persistent_agent_state(
            redis_client=r,
            platform=platform,
            scope=scope,
            state=agent_state,
        )
    else:
        _save_persistent_agent_state(
            redis_client=r,
            platform=platform,
            scope=scope,
            state=agent_state,
        )
    def _continue_allowed_within_limits() -> bool:
        rounds_left = effective_max_rounds == 0 or rounds_used < effective_max_rounds
        tools_left = effective_max_tool_calls == 0 or tool_calls_used < effective_max_tool_calls
        return rounds_left and tools_left

    async def _run_tool_progress(
        *,
        progress_args: Dict[str, Any],
        tool_call: Dict[str, Any],
    ) -> float:
        """Generate and deliver progress without blocking post-tool processing."""
        progress_started = time.perf_counter()
        wait_text, wait_payload = await _tool_start_progress(**progress_args)
        generation_ms = (time.perf_counter() - progress_started) * 1000.0
        func = _canonical_tool_name(str(tool_call.get("function") or "").strip())
        await execution.dispatch_wait_callback(
            wait_callback,
            func=func,
            plugin_obj=media_tools.get_tool(func) or registry.get(func),
            wait_text=wait_text,
            wait_payload=wait_payload,
        )
        return generation_ms

    async def _settle_tool_progress(task: Optional[asyncio.Task[float]]) -> None:
        nonlocal progress_ms_total
        if task is None:
            return
        try:
            progress_ms_total += max(0.0, float(await task))
        except asyncio.CancelledError:
            raise
        except Exception:
            # Progress delivery is best-effort and must not fail a completed tool.
            return

    async def _cancel_tool_progress(task: Optional[asyncio.Task[float]]) -> None:
        if task is None or task.done():
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    def _remember_failed_source_for_step(step_id: str, candidate: Any) -> str:
        normalized = _canonical_web_source_url(candidate)
        if not normalized:
            return ""
        step_failed_source_urls.setdefault(step_id, set()).add(normalized)
        turn_failed_source_urls.add(normalized)
        page_key = _canonical_web_source_page(normalized)
        if page_key:
            step_failed_source_pages.setdefault(step_id, set()).add(page_key)
        return normalized

    def _failed_sources_for_step(step_id: str, *, limit: int = 6) -> List[str]:
        out: List[str] = []
        seen: set[str] = set()
        for bucket in (step_failed_source_urls.get(step_id, set()), turn_failed_source_urls):
            for value in sorted(bucket):
                token = str(value or "").strip()
                if not token or token in seen:
                    continue
                seen.add(token)
                out.append(token)
                if len(out) >= max(1, int(limit or 6)):
                    return out
        return out

    def _tool_call_matches_failed_source(step_id: str, tool_call: Optional[Dict[str, Any]]) -> str:
        candidate = _tool_call_primary_web_url(tool_call)
        if not candidate:
            return ""
        if candidate in step_failed_source_urls.get(step_id, set()):
            return candidate
        if candidate in turn_failed_source_urls:
            return candidate
        page_key = _canonical_web_source_page(candidate)
        if page_key and page_key in step_failed_source_pages.get(step_id, set()):
            return candidate
        return ""

    def _clear_step_failure_state(step_id: str) -> None:
        step_failed_source_urls.pop(step_id, None)
        step_failed_source_pages.pop(step_id, None)

    def _blocked_step_message(reason: str) -> str:
        # Only steps with actual results can count toward partial completion.
        done = len(completed_tool_steps)
        if done:
            return f"I completed {done} of {structured_plan_total_steps} steps. {reason}"
        return reason

    async def _mark_auto_continue_from_head(
        *,
        head: str,
        final_text: str,
        user_request_text: str,
    ) -> None:
        del head, final_text, user_request_text
        return

    async def _compose_final_answer_text(
        *,
        checker_decision: Optional[Dict[str, Any]],
        draft_response_text: str,
        user_request_text: str,
        tool_result_payload: Optional[Dict[str, Any]],
    ) -> str:
        nonlocal hermes_final_ms_total, hermes_final_debug
        base_text = _select_final_answer_text(
            checker_decision=checker_decision,
            draft_response=draft_response_text,
            user_text=user_request_text,
            tool_result=tool_result_payload,
        )
        composed_text = base_text
        hermes_core_context = "" if tool_used else hermes_context_message
        current_hermes_debug: Dict[str, Any] = {}

        hermes_render = _run_hermes_final_render(
            llm_client=llm_client_hermes,
            platform=platform,
            user_text=user_request_text,
            goal=astraeus_goal or turn_request_text or current_user_turn_text,
            mode="direct",
            instruction="",
            base_text=composed_text,
            completed_steps=completed_tool_steps,
            full_tool_results=raw_tool_payload_history,
            recent_history=hermes_recent_history,
            core_context_message=hermes_core_context,
            platform_preamble=platform_preamble,
            max_tokens=None,
            debug_out=current_hermes_debug,
            stream_callback=response_callback,
        )
        hermes_started = time.perf_counter()
        try:
            if HYDRA_HERMES_FINAL_RENDER_TIMEOUT_SECONDS > 0:
                hermes_text = await asyncio.wait_for(
                    hermes_render,
                    timeout=HYDRA_HERMES_FINAL_RENDER_TIMEOUT_SECONDS,
                )
            else:
                hermes_text = await hermes_render
        except asyncio.TimeoutError:
            hermes_text = ""
        finally:
            hermes_elapsed_ms = (time.perf_counter() - hermes_started) * 1000.0
            hermes_final_ms_total += hermes_elapsed_ms
            current_hermes_debug["wall_ms"] = int(max(0.0, hermes_elapsed_ms))
            hermes_final_debug = dict(current_hermes_debug)
        if hermes_text:
            composed_text = hermes_text
            await _mark_auto_continue_from_head(
                head="hermes",
                final_text=composed_text,
                user_request_text=user_request_text,
            )
        return composed_text

    def _finish(
        *,
        text: str,
        status: str,
        checker_action_value: str,
        checker_reason_value: str,
        planner_kind_value: Optional[str] = None,
        planner_text_is_tool_candidate_value: Optional[bool] = None,
        planned_tool_override: Optional[Dict[str, Any]] = None,
        validation_status_override: Optional[Dict[str, Any]] = None,
        retry_tool: Optional[Dict[str, Any]] = None,
        attempted_tool_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        nonlocal agent_state
        final_status = str(status or "").strip() or "done"
        final_checker_action = str(checker_action_value or "").strip() or "FINAL_ANSWER"
        final_checker_reason = str(checker_reason_value or "").strip()
        final_text_raw = str(text or "").strip()

        final_text = _sanitize_user_text(final_text_raw, platform=platform, tool_used=tool_used)
        outcome_value, outcome_reason_value = _normalize_outcome(final_status, final_checker_reason)
        total_ms = int(max(0.0, (time.perf_counter() - turn_started_at) * 1000.0))
        reasoning_traces = _hydra_reasoning_traces(
            astraeus_debug=astraeus_debug,
            thanatos_debug=thanatos_debug,
            hermes_chat_debug=hermes_chat_debug,
            hermes_final_debug=hermes_final_debug,
        )
        primary_reasoning = reasoning_traces[-1] if reasoning_traces else {}

        if (continuation_key is not None and outcome_value == "done" and tool_calls_used == 1
                and structured_plan_total_steps == 1 and not next_pending_interaction
                and (direct_followup or astraeus_relation == "standalone")
                and isinstance(tool_result_for_checker, dict) and tool_result_for_checker.get("ok") is True):
            continuation.remember(
                continuation_key, turn_id, tool_capabilities, attempted_tool_for_ledger, user_text, final_text,
                previous=previous_action if direct_followup else None, history=history,
            )
        _save_persistent_agent_state(
            redis_client=r,
            platform=platform,
            scope=scope,
            state=agent_state,
        )
        _write_hydra_ledger(
            redis_client=r,
            platform=platform,
            scope=scope,
            turn_id=turn_id,
            llm=llm_label,
            user_message=user_text,
            planned_tool=planned_tool_override if planned_tool_override is not None else planned_tool,
            validation_status=validation_status_override if validation_status_override is not None else validation_status,
            tool_result=tool_result_for_checker,
            checker_action=final_checker_action,
            assistant_response=final_text,
            retry_count=max(0, int(critic_continue_count)),
            checker_reason=final_checker_reason,
            planner_kind=planner_kind_value if planner_kind_value is not None else planner_kind,
            planner_text_is_tool_candidate=(
                planner_text_is_tool_candidate_value
                if planner_text_is_tool_candidate_value is not None
                else planner_text_is_tool_candidate
            ),
            outcome=outcome_value,
            outcome_reason=outcome_reason_value,
            planner_ms=int(max(0.0, astraeus_ms_total)),
            astraeus_route_ms=int(max(0.0, astraeus_route_ms_total)),
            thanatos_ms=int(max(0.0, thanatos_ms_total)),
            progress_ms=int(max(0.0, progress_ms_total)),
            state_update_ms=int(max(0.0, state_update_ms_total)),
            state_update_deterministic_count=state_update_deterministic_count,
            state_update_llm_count=state_update_llm_count,
            tool_ms=int(max(0.0, tool_ms_total)),
            # Retained in the ledger schema for older metrics readers. The
            # retired Minos checker is no longer part of the active turn path.
            checker_ms=0,
            hermes_chat_ms=int(max(0.0, hermes_chat_ms_total)),
            hermes_final_ms=int(max(0.0, hermes_final_ms_total)),
            total_ms=total_ms,
            hermes_llm=hermes_llm_label,
            astraeus_debug=_debug_without_reasoning_content(astraeus_debug),
            thanatos_debug=_debug_without_reasoning_content(thanatos_debug),
            hermes_chat_debug=_debug_without_reasoning_content(hermes_chat_debug),
            hermes_final_debug=_debug_without_reasoning_content(hermes_final_debug),
            retry_tool=retry_tool,
            rounds_used=rounds_used,
            tool_calls_used=tool_calls_used,
            agent_state=agent_state,
            origin_preview=origin_preview,
            attempted_tool=attempted_tool_override if attempted_tool_override is not None else attempted_tool_for_ledger,
            reasoning_traces=reasoning_traces,
            turn_branch=turn_branch,
            pending_interaction=next_pending_interaction,
        )
        _write_hydra_metrics(
            redis_client=r,
            platform=platform,
            total_tools_called=tool_calls_used,
            total_repairs=repairs_used_count,
            validation_failures=validation_failures_count,
            tool_failures=tool_failures_count,
        )
        return {
            "text": final_text,
            "status": final_status,
            "task_id": task_id,
            "task_name": task_name,
            "turn_branch": turn_branch,
            "pending_interaction": dict(next_pending_interaction) if isinstance(next_pending_interaction, dict) else None,
            "auto_continue_requested": bool(auto_continue_requested and final_status == "done"),
            "auto_continue_head": auto_continue_head if final_status == "done" else "",
            "artifacts": artifacts_out,
            "raw_tool_payload": raw_tool_payload_out,
            "normalized_minos_result": normalized_checker_result_out,
            "normalized_checker_result": normalized_checker_result_out,
            "reasoning_content": str(primary_reasoning.get("content") or ""),
            "reasoning_summary": str(primary_reasoning.get("summary") or ""),
            "reasoning_traces": reasoning_traces,
        }

    if turn_branch == "clarify" and not structured_plan_queue:
        planner_kind = "clarify"
        checker_reason = "needs_user_input"
        clarification_text = pending_interaction_helpers.clarification_text(
            next_pending_interaction,
            preferred=astraeus_question,
        )
        return _finish(
            text=clarification_text,
            status="blocked",
            checker_action_value="NEED_USER_INFO",
            checker_reason_value=checker_reason,
            planner_kind_value=planner_kind,
        )

    if turn_branch == "reject" and not structured_plan_queue:
        planner_kind = "reject"
        checker_reason = "declined"
        return _finish(
            text="Okay.",
            status="done",
            checker_action_value="FINAL_ANSWER",
            checker_reason_value=checker_reason,
            planner_kind_value=planner_kind,
        )

    if not structured_plan_queue:
        # If planning returns no executable steps and mode is unknown,
        # prefer conversational fallback over a hard block.
        if astraeus_mode in {"chat", "unknown"}:
            chat_started = time.perf_counter()
            current_chat_debug: Dict[str, Any] = {}
            chat_result = await _run_chat_fallback_reply(
                llm_client=llm_client_chat,
                platform=platform,
                user_text=current_user_turn_text,
                history=history,
                registry=registry,
                enabled_predicate=enabled_predicate,
                redis_client=r,
                memory_context_message=chat_context_message,
                pending_interaction=next_pending_interaction,
                platform_preamble=platform_preamble,
                max_history_items=chat_history_max_items,
                max_tokens=None,
                debug_out=current_chat_debug,
                stream_callback=response_callback,
            )
            chat_text = _coerce_text(chat_result.get("text")) if isinstance(chat_result, dict) else ""
            chat_elapsed_ms = (time.perf_counter() - chat_started) * 1000.0
            hermes_chat_ms_total += chat_elapsed_ms
            current_chat_debug["wall_ms"] = int(max(0.0, chat_elapsed_ms))
            hermes_chat_debug = dict(current_chat_debug)
            planner_kind = "answer"
            planner_text_is_tool_candidate = False
            checker_reason = "complete"
            chat_final_text = chat_text or _generic_chat_fallback_text(current_user_turn_text)
            pending_from_chat = (
                chat_result.get("pending_interaction")
                if isinstance(chat_result, dict)
                else None
            )
            if isinstance(pending_from_chat, dict):
                next_pending_interaction = pending_interaction_helpers.save_pending_interaction(
                    r,
                    platform=platform,
                    scope=scope,
                    interaction=pending_from_chat,
                    available_tool_ids=available_execution_tool_ids,
                    source_turn_id=turn_id,
                )
                if isinstance(next_pending_interaction, dict):
                    pending_question = pending_interaction_helpers.clarification_text(next_pending_interaction)
                    agent_state["open_questions"] = [pending_question]
            await _mark_auto_continue_from_head(
                head="hermes",
                final_text=chat_final_text,
                user_request_text=turn_request_text or current_user_turn_text or user_text,
            )
            return _finish(
                text=chat_final_text,
                status="done",
                checker_action_value="FINAL_ANSWER",
                checker_reason_value=checker_reason,
            )
        checker_reason = "planning_timeout" if planning_timed_out else "planning_failed"
        return _finish(
            text=(
                "I ran out of time while planning this request. Please try again."
                if planning_timed_out
                else "I couldn’t prepare a plan for this request. Please try again."
            ),
            status="blocked",
            checker_action_value="FAIL",
            checker_reason_value=checker_reason,
        )

    while (
        (effective_max_rounds == 0 or rounds_used < effective_max_rounds)
        and (effective_max_tool_calls == 0 or tool_calls_used < effective_max_tool_calls)
    ):
        rounds_used += 1
        planned_tool = None
        current_plan_step = structured_plan_queue[0] if structured_plan_queue else None
        round_request_text = (
            str((current_plan_step or {}).get("nl") or "").strip()
            if isinstance(current_plan_step, dict)
            else ""
        ) or turn_request_text
        current_step_id = (
            _short_text((current_plan_step or {}).get("id"), limit=24)
            if isinstance(current_plan_step, dict)
            else ""
        ) or "ad_hoc"

        state_message = _agent_state_prompt_message(
            agent_state,
            fallback_goal=astraeus_goal or turn_request_text or user_text,
        )
        native_tool = _native_tool_for_step(
            current_plan_step=current_plan_step,
            platform=platform,
            registry=registry,
            enabled_predicate=enabled_predicate,
            origin=origin_payload,
            reference_edit=direct_followup,
        )
        thanatos_messages: List[Dict[str, Any]] = [
            {"role": "system", "content": _thanatos_native_tools_system_prompt(platform)},
        ]
        thanatos_messages.extend([
            {
                "role": "system",
                "content": _thanatos_focus_prompt(
                    current_user_text=current_user_turn_text,
                    turn_request_text=round_request_text,
                ),
            },
        ])
        thanatos_messages.append({"role": "system", "content": _current_datetime_context_message()})
        thanatos_messages.append({"role": "system", "content": state_message})
        previous_step_payload_prompt = _thanatos_previous_step_payloads_prompt(raw_tool_payload_history)
        if previous_step_payload_prompt:
            thanatos_messages.append({"role": "system", "content": previous_step_payload_prompt})
        artifact_manifest_prompt = _available_artifacts_prompt(turn_available_artifacts)
        if artifact_manifest_prompt:
            thanatos_messages.append({"role": "system", "content": artifact_manifest_prompt})
        result_memory_prompt = _result_memory_prompt(
            _state_result_memory(
                agent_state.get("result_memory"),
                max_sets=result_memory_max_sets,
                max_items=result_memory_max_items,
            )
        )
        if result_memory_prompt:
            thanatos_messages.append({"role": "system", "content": result_memory_prompt})
        if isinstance(current_plan_step, dict):
            current_failed_sources = _failed_sources_for_step(current_step_id, limit=6)
            thanatos_messages.append(
                {
                    "role": "system",
                    "content": _thanatos_execution_step_prompt(
                        intent=str(current_plan_step.get("intent") or ""),
                        nl=str(current_plan_step.get("nl") or ""),
                        goal=astraeus_goal or turn_request_text or current_user_turn_text,
                        repair_hint="",
                        tool_hint=str(current_plan_step.get("tool_hint") or ""),
                        blocked_sources=current_failed_sources,
                    ),
                }
            )
        thanatos_messages = _with_platform_preamble(
            thanatos_messages,
            platform_preamble=tool_platform_preamble,
        )
        thanatos_messages.append(_execution_request_message(
            instruction=round_request_text, user_text=current_user_turn_text,
            relation=astraeus_relation, history=execution_history, verified_followup=direct_followup,
        ))

        current_thanatos_debug: Dict[str, Any] = {
            "round": int(rounds_used),
            "step_id": str(current_step_id or ""),
            "expected_tool": str((current_plan_step or {}).get("tool_hint") or ""),
        }
        if native_tool:
            _, thanatos_ms, native_tool_call = await _run_thanatos_step(
                llm_client=llm_client_thanatos,
                thanatos_messages=thanatos_messages,
                max_tokens=None,
                native_tools=[native_tool],
                debug_out=current_thanatos_debug,
            )
        else:
            thanatos_ms = 0.0
            native_tool_call = None
            current_thanatos_debug["native_tools_requested"] = False
            current_thanatos_debug["native_tool_call"] = False
            current_thanatos_debug["completion_chars"] = 0
            current_thanatos_debug["wall_ms"] = 0
        thanatos_debug = dict(current_thanatos_debug)
        thanatos_ms_total += thanatos_ms

        # Stop before final rendering or streaming. A proposed reply and any
        # previous step's successful result are not evidence of this execution.
        if not native_tool_call:
            return _finish(
                text=_blocked_step_message("I couldn't run that action. No command was sent."), status="blocked",
                checker_action_value="FAIL",
                checker_reason_value="step_not_executed",
            )

        expected_tool = _canonical_tool_name((current_plan_step or {}).get("tool_hint") or "")
        if not expected_tool or _canonical_tool_name(native_tool_call.get("function")) != expected_tool:
            return _finish(
                text=_blocked_step_message("I couldn't match the action to the selected tool. No command was sent."),
                status="blocked", checker_action_value="FAIL", checker_reason_value="validation_failed:tool_mismatch",
            )
        thanatos_text = json.dumps(native_tool_call, ensure_ascii=False, separators=(",", ":"))
        planner_kind = "native_tool"
        planner_text_is_tool_candidate = True
        tool_eval = await _validate_or_recover_tool_call(
            llm_client=llm_client_ai_calls,
            text=thanatos_text,
            platform=platform,
            registry=registry,
            enabled_predicate=enabled_predicate,
            tool_index=tool_index,
            user_text=round_request_text,
            origin=origin_payload,
            scope=scope,
            history_messages=execution_history,
            context=context if isinstance(context, dict) else {},
            platform_preamble=tool_platform_preamble,
        )
        validation_status = (
            tool_eval.get("validation_status")
            if isinstance(tool_eval.get("validation_status"), dict)
            else validation_status
        )
        attempted_tool_for_ledger = str(tool_eval.get("attempted_tool") or attempted_tool_for_ledger or "")
        if bool(tool_eval.get("repair_used")):
            repairs_used_count += 1
            planner_kind = "repaired_tool"

        if not bool(tool_eval.get("ok")):
            reason = str(tool_eval.get("reason") or "invalid_tool_call")
            recovery_text = str(tool_eval.get("recovery_text_if_blocked") or DEFAULT_CLARIFICATION).strip()
            failed_planned_tool = tool_eval.get("tool_call")
            if not isinstance(failed_planned_tool, dict):
                failed_planned_tool = {"function": "invalid_tool_call", "arguments": {}}
            if reason == "repair_returned_answer":
                planner_kind = "repaired_answer"
                recovery_text = "I couldn't prepare a valid command. No command was sent."
            validation_failures_count += 1
            checker_reason = f"validation_failed:{reason}"
            return _finish(
                text=_blocked_step_message(recovery_text),
                status="blocked",
                checker_action_value="NEED_USER_INFO",
                checker_reason_value=checker_reason,
                planned_tool_override=failed_planned_tool,
                validation_status_override=validation_status,
                attempted_tool_override=str(tool_eval.get("attempted_tool") or ""),
            )

        planned_tool = tool_eval.get("tool_call") if isinstance(tool_eval.get("tool_call"), dict) else None
        if not planned_tool:
            validation_failures_count += 1
            checker_reason = "validation_failed:invalid_tool_call"
            return _finish(
                text=DEFAULT_CLARIFICATION,
                status="blocked",
                checker_action_value="NEED_USER_INFO",
                checker_reason_value=checker_reason,
                planned_tool_override={"function": "invalid_tool_call", "arguments": {}},
                validation_status_override=validation_status,
            )
        attempted_tool_for_ledger = str((planned_tool or {}).get("function") or attempted_tool_for_ledger or "")

        planned_tool = _autofix_image_describe_tool_call(
            planned_tool,
            turn_available_artifacts,
        )
        if _canonical_tool_name(planned_tool.get("function")) != expected_tool:
            # A malformed call or repair must never substitute a different action.
            return _finish(
                text=DEFAULT_CLARIFICATION, status="blocked",
                checker_action_value="NEED_USER_INFO", checker_reason_value="validation_failed:tool_mismatch",
            )
        blocked_source = _tool_call_matches_failed_source(current_step_id, planned_tool)
        if blocked_source:
            checker_reason = "blocked_failed_source_repeat"
            return _finish(
                text=(
                    f"I already tried that source and it failed: {blocked_source}. "
                    "Do you want me to try a different link or stop?"
                ),
                status="blocked",
                checker_action_value="NEED_USER_INFO",
                checker_reason_value=checker_reason,
                retry_tool=queued_retry_tool_for_ledger,
            )
        tool_used = True
        tool_user_text = round_request_text
        tool_context = context
        if planned_tool.get("function") == "run_terminal_task":
            # round_request_text and arguments.request are model-written plan
            # steps. Neither is a lossless source for connection details or
            # follow-ups such as "go ahead". Pass the actual conversation out of
            # band so it cannot be replaced by generated tool arguments.
            tool_context = {
                **(context if isinstance(context, dict) else {}),
                "terminal_request_context": terminal_request_context(user_text, history_messages),
            }
        _set_active_chat_job_current_tool(
            active_job_id,
            _active_chat_job_tool_label(tool_call=planned_tool, registry=registry),
        )
        tool_started = time.perf_counter()
        tool_origin_payload = dict(origin_payload) if isinstance(origin_payload, dict) else {}
        if raw_tool_payload_history:
            tool_origin_payload["tool_results_full"] = [
                _hermes_safe_tool_payload(item)
                for item in raw_tool_payload_history[-8:]
                if isinstance(item, dict)
            ]
        progress_args = {
            "llm_client": llm_client_ai_calls,
            "platform": platform,
            "tool_call": planned_tool,
            "round_request_text": tool_user_text,
            "current_plan_step": (
                current_plan_step if isinstance(current_plan_step, dict) else None
            ),
            "completed_steps_count": len(completed_tool_steps),
            "total_plan_steps": structured_plan_total_steps,
            "target_context": {
                "device": origin_payload.get("device_name"),
                "room": origin_payload.get("room_name"),
                "area": origin_payload.get("area_name"),
            },
            "platform_preamble": tool_platform_preamble,
            "max_tokens": None,
        }
        progress_delivery_task: Optional[asyncio.Task[float]] = None
        try:
            if admin_guard is None:
                # Progress generation/playback and tool execution are independent.
                # Keep the spoken status, but let result normalization, state
                # updates, and final rendering continue underneath its playback.
                doer_exec, progress_delivery_task = await execution.execute_while_progress_runs(
                    progress_awaitable=_run_tool_progress(
                        progress_args=progress_args,
                        tool_call=planned_tool,
                    ),
                    tool_awaitable=_execute_tool_call(
                        llm_client=llm_client_ai_calls,
                        tool_call=planned_tool,
                        platform=platform,
                        registry=registry,
                        enabled_predicate=enabled_predicate,
                        context=tool_context,
                        user_text=tool_user_text,
                        origin=tool_origin_payload,
                        scope=scope,
                        wait_callback=None,
                        progress_callback=wait_callback,
                        wait_text="",
                        wait_payload=None,
                        admin_guard=None,
                    ),
                )
            else:
                progress_started = time.perf_counter()
                wait_text, wait_payload = await _tool_start_progress(**progress_args)
                progress_ms_total += (
                    time.perf_counter() - progress_started
                ) * 1000.0
                doer_exec = await _execute_tool_call(
                    llm_client=llm_client_ai_calls,
                    tool_call=planned_tool,
                    platform=platform,
                    registry=registry,
                    enabled_predicate=enabled_predicate,
                    context=tool_context,
                    user_text=tool_user_text,
                    origin=tool_origin_payload,
                    scope=scope,
                    wait_callback=wait_callback,
                    progress_callback=wait_callback,
                    wait_text=wait_text,
                    wait_payload=wait_payload,
                    admin_guard=admin_guard,
                )
        finally:
            _set_active_chat_job_current_tool(active_job_id, "")
        tool_ms_total += (time.perf_counter() - tool_started) * 1000.0
        raw_payload = doer_exec.get("payload")
        raw_tool_payload_out = raw_payload if isinstance(raw_payload, dict) else None
        if isinstance(raw_tool_payload_out, dict) and raw_tool_payload_out:
            safe_tool_payload_out = _hermes_safe_tool_payload(raw_tool_payload_out)
            if safe_tool_payload_out:
                raw_tool_payload_history.append(safe_tool_payload_out)
        tool_result_for_checker = doer_exec.get("checker_result")
        if not isinstance(tool_result_for_checker, dict):
            tool_result_for_checker = doer_exec.get("minos_result")
        normalized_checker_result_out = tool_result_for_checker if isinstance(tool_result_for_checker, dict) else None
        if isinstance(tool_result_for_checker, dict) and not bool(tool_result_for_checker.get("ok")):
            tool_failures_count += 1
            failed_source = _tool_call_primary_web_url(planned_tool)
            _remember_failed_source_for_step(current_step_id, failed_source)
        draft_response = str((tool_result_for_checker or {}).get("summary_for_user") or "").strip()
        if isinstance(tool_result_for_checker, dict) and bool(tool_result_for_checker.get("ok")):
            _clear_step_failure_state(current_step_id)
            completed_tool_steps.append(
                {
                    "request": str(tool_user_text or round_request_text or "").strip(),
                    "summary": draft_response,
                }
            )
        new_turn_artifacts = _turn_artifacts_from_tool_payload(raw_payload)
        if new_turn_artifacts:
            try:
                save_conversation_artifacts(
                    r,
                    platform=platform,
                    scope=scope,
                    artifacts=new_turn_artifacts,
                )
            except Exception:
                pass
        try:
            stored_conversation_artifacts = load_conversation_artifacts(
                r,
                platform=platform,
                scope=scope,
                limit=16,
            )
        except Exception:
            stored_conversation_artifacts = []
        turn_available_artifacts = _merge_turn_artifacts(
            stored_conversation_artifacts or turn_available_artifacts,
            new_turn_artifacts,
        )
        if turn_available_artifacts:
            origin_payload["available_artifacts"] = [dict(item) for item in turn_available_artifacts]
        else:
            origin_payload.pop("available_artifacts", None)
        artifacts = new_turn_artifacts if new_turn_artifacts else ((tool_result_for_checker or {}).get("artifacts") or [])
        if isinstance(artifacts, list):
            for item in artifacts:
                if not isinstance(item, dict):
                    continue
                artifacts_out.append(item)
                if len(artifacts_out) >= 12:
                    break
        tool_calls_used += 1

        if planned_tool.get("function") == "run_terminal_task":
            # Terminal received the whole natural-language request, not this
            # planner's substep. Its result ends this handoff; replaying the
            # remaining outer plan could repeat work or change the request.
            structured_plan_queue = []
            agent_state = _sync_agent_state_with_plan_queue(
                agent_state=agent_state,
                plan_queue=[],
                fallback_goal=turn_request_text or user_text,
            )
            terminal_payload = raw_payload if isinstance(raw_payload, dict) else {}
            terminal_ok = bool(terminal_payload.get("ok"))
            terminal_data = terminal_payload.get("data") or {}
            terminal_question = terminal_data.get("question") if isinstance(terminal_data, dict) else None
            if isinstance(terminal_question, dict):
                next_pending_interaction = pending_interaction_helpers.save_pending_interaction(
                    r, platform=platform, scope=scope,
                    interaction={"kind": "clarification", "tool_hint": "run_terminal_task",
                        "goal": turn_request_text or user_text, "question": terminal_question.get("question"),
                        "choices": terminal_question.get("choices") or []},
                    available_tool_ids=available_execution_tool_ids, source_turn_id=turn_id,
                )
            terminal_error = terminal_payload.get("error")
            terminal_text = str(terminal_payload.get("summary_for_user") or "").strip()
            if not terminal_text and isinstance(terminal_error, dict):
                terminal_text = str(terminal_error.get("message") or "").strip()
            await _settle_tool_progress(progress_delivery_task)
            return _finish(
                text=terminal_text or draft_response or "Terminal did not return a result.",
                status="done" if terminal_ok else "blocked",
                checker_action_value="FINAL_ANSWER" if terminal_ok else "FAIL",
                checker_reason_value="complete" if terminal_ok else "terminal_task_failed",
            )

        turn_draft_response = _multi_step_turn_draft(
            completed_steps=completed_tool_steps,
            fallback_draft=draft_response,
        )
        tool_succeeded = (
            isinstance(tool_result_for_checker, dict)
            and bool(tool_result_for_checker.get("ok"))
        )
        final_render_task: Optional[asyncio.Task[str]] = None
        if tool_succeeded and len(structured_plan_queue) <= 1:
            final_render_task = asyncio.create_task(
                _compose_final_answer_text(
                    checker_decision=None,
                    draft_response_text=turn_draft_response,
                    user_request_text=turn_request_text or user_text,
                    tool_result_payload=tool_result_for_checker,
                )
            )

        try:
            state_update_started = time.perf_counter()
            state_update_mode: Dict[str, str] = {}
            agent_state = await _run_thanatos_state_update(
                llm_client=llm_client_thanatos,
                platform=platform,
                user_request=tool_user_text or turn_request_text,
                prior_state=agent_state,
                tool_call=planned_tool,
                tool_result=tool_result_for_checker,
                max_tokens=None,
                structured_plan_step=current_plan_step,
                mode_out=state_update_mode,
            )
            state_update_ms_total += (
                time.perf_counter() - state_update_started
            ) * 1000.0
            if state_update_mode.get("mode") == "deterministic":
                state_update_deterministic_count += 1
            else:
                state_update_llm_count += 1
            if structured_plan_queue:
                agent_state = _sync_agent_state_with_plan_queue(
                    agent_state=agent_state,
                    plan_queue=structured_plan_queue,
                    fallback_goal=astraeus_goal or turn_request_text or user_text,
                )
            agent_state = _remember_tool_result_in_agent_state(
                agent_state=agent_state,
                tool_call=planned_tool,
                raw_payload=(raw_payload if isinstance(raw_payload, dict) else None),
                tool_result=(tool_result_for_checker if isinstance(tool_result_for_checker, dict) else None),
                request_text=str(tool_user_text or round_request_text or turn_request_text or "").strip(),
                fallback_goal=astraeus_goal or turn_request_text or user_text,
                max_sets=result_memory_max_sets,
                max_items=result_memory_max_items,
            )
            _save_persistent_agent_state(
                redis_client=r,
                platform=platform,
                scope=scope,
                state=agent_state,
            )
        except BaseException:
            if final_render_task is not None and not final_render_task.done():
                final_render_task.cancel()
                await asyncio.gather(final_render_task, return_exceptions=True)
            await _cancel_tool_progress(progress_delivery_task)
            raise

        if tool_succeeded:
            structured_plan_queue = structured_plan_queue[1:]
            _clear_step_failure_state(current_step_id)
            agent_state = _sync_agent_state_with_plan_queue(
                agent_state=agent_state,
                plan_queue=structured_plan_queue,
                fallback_goal=astraeus_goal or turn_request_text or user_text,
            )
            _save_persistent_agent_state(
                redis_client=r,
                platform=platform,
                scope=scope,
                state=agent_state,
            )
            if not structured_plan_queue:
                final_text_candidate = (
                    await final_render_task
                    if final_render_task is not None
                    else await _compose_final_answer_text(
                        checker_decision=None,
                        draft_response_text=turn_draft_response,
                        user_request_text=turn_request_text or user_text,
                        tool_result_payload=tool_result_for_checker,
                    )
                )
                await _settle_tool_progress(progress_delivery_task)
                checker_reason = _tool_failure_checker_reason(tool_result_for_checker) or "complete"
                return _finish(
                    text=final_text_candidate,
                    status="done",
                    checker_action_value="FINAL_ANSWER",
                    checker_reason_value=checker_reason,
                    retry_tool=queued_retry_tool_for_ledger,
                )
            await _settle_tool_progress(progress_delivery_task)
            checker_reason = "continue_plan_step"
            critic_continue_count += 1
            continue

        checker_reason = _tool_failure_checker_reason(tool_result_for_checker) or "tool_failed"
        # A failed tool may provide a useful user-facing error. Do not ask a
        # narrator to infer the outcome from old successes or earlier steps.
        failure = _short_text((tool_result_for_checker or {}).get("summary_for_user"), limit=700)
        await _settle_tool_progress(progress_delivery_task)
        return _finish(
            text=_blocked_step_message(failure or "I couldn't confirm that the action succeeded."),
            status="blocked",
            checker_action_value="FAIL",
            checker_reason_value=checker_reason,
            retry_tool=queued_retry_tool_for_ledger,
        )

    pending_question = _state_first_open_question(agent_state)
    if pending_question:
        checker_reason = "needs_user_input"
        return _finish(
            text=pending_question,
            status="blocked",
            checker_action_value="NEED_USER_INFO",
            checker_reason_value=checker_reason,
            retry_tool=queued_retry_tool_for_ledger,
        )

    if structured_plan_queue:
        return _finish(
            text=_blocked_step_message("I reached the execution limit before I could finish the request."),
            status="blocked", checker_action_value="FAIL", checker_reason_value="budget_exhausted",
            retry_tool=queued_retry_tool_for_ledger,
        )

    best_effort = _state_best_effort_answer(
        state=agent_state,
        draft_response=_multi_step_turn_draft(
            completed_steps=completed_tool_steps,
            fallback_draft=draft_response,
        ),
        tool_result=tool_result_for_checker,
    )
    checker_reason = _tool_failure_checker_reason(tool_result_for_checker) or "complete"
    final_text_candidate = await _compose_final_answer_text(
        checker_decision=None,
        draft_response_text=best_effort,
        user_request_text=turn_request_text or user_text,
        tool_result_payload=tool_result_for_checker,
    )
    return _finish(
        text=final_text_candidate,
        status="done",
        checker_action_value="FINAL_ANSWER",
        checker_reason_value=checker_reason,
        retry_tool=queued_retry_tool_for_ledger,
    )


async def run_hydra_turn(
    *,
    llm_client: Any,
    platform: str,
    history_messages: List[Dict[str, Any]],
    registry: Dict[str, Any],
    enabled_predicate: Optional[Callable[[str], bool]] = None,
    context: Optional[Dict[str, Any]] = None,
    user_text: str,
    scope: str,
    task_id: Optional[str] = None,
    origin: Optional[Dict[str, Any]] = None,
    wait_callback: Optional[Callable[..., Any]] = None,
    response_callback: Optional[Callable[[str], Any]] = None,
    admin_guard: Optional[Callable[[str], Optional[Dict[str, Any]]]] = None,
    redis_client: Any = None,
    max_rounds: Optional[int] = None,
    max_tool_calls: Optional[int] = None,
    platform_preamble: str = "",
    tool_platform_preamble: Optional[str] = None,
) -> Dict[str, Any]:
    active_job_id = _register_active_chat_job(
        platform=platform,
        scope=scope,
        origin=origin,
        task_name=_task_name_from_text(user_text, fallback="Hydra task"),
    )
    try:
        r = redis_client or default_redis
        llm_pool = await _build_hydra_llm_client_pool(
            base_llm_client=llm_client,
            redis_client=r,
        )
        try:
            current_user_text = str(user_text or "")
            current_history_messages = list(history_messages or [])
            current_context = dict(context) if isinstance(context, dict) else context
            current_origin = dict(origin) if isinstance(origin, dict) else origin
            result: Dict[str, Any] = {}
            max_head_auto_continues = 2

            for auto_continue_depth in range(max_head_auto_continues + 1):
                result = await _run_hydra_turn_impl(
                    llm_client=llm_client,
                    llm_clients=llm_pool.role_clients,
                    platform=platform,
                    history_messages=current_history_messages,
                    registry=registry,
                    enabled_predicate=enabled_predicate,
                    context=current_context,
                    user_text=current_user_text,
                    scope=scope,
                    task_id=task_id,
                    active_job_id=active_job_id,
                    origin=current_origin,
                    wait_callback=wait_callback,
                    response_callback=response_callback,
                    admin_guard=admin_guard,
                    redis_client=r,
                    max_rounds=max_rounds,
                    max_tool_calls=max_tool_calls,
                    platform_preamble=platform_preamble,
                    tool_platform_preamble=tool_platform_preamble,
                )
                if not (
                    isinstance(result, dict)
                    and str(result.get("status") or "").strip().lower() == "done"
                    and bool(result.get("auto_continue_requested"))
                ):
                    return result
                if auto_continue_depth >= max_head_auto_continues:
                    result["auto_continue_requested"] = False
                    result["auto_continue_limit_reached"] = True
                    return result

                previous_user_text = str(current_user_text or "").strip()
                previous_assistant_text = _coerce_text(result.get("text")).strip()
                next_history = list(current_history_messages or [])
                if previous_user_text:
                    next_history.append({"role": "user", "content": previous_user_text})
                if previous_assistant_text:
                    next_history.append({"role": "assistant", "content": previous_assistant_text})

                current_history_messages = next_history
                current_user_text = "continue"
                current_context = dict(current_context) if isinstance(current_context, dict) else {}
                current_context["auto_continue_from_head"] = str(result.get("auto_continue_head") or "")
                current_context["auto_continue_depth"] = auto_continue_depth + 1
                current_origin = dict(current_origin) if isinstance(current_origin, dict) else {}
                current_origin["auto_continue_from_head"] = str(result.get("auto_continue_head") or "")
                current_origin["auto_continue_depth"] = auto_continue_depth + 1

            return result
        finally:
            await llm_pool.aclose()
    finally:
        _unregister_active_chat_job(active_job_id)
