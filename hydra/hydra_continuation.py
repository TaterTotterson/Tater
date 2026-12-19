"""Short-lived evidence for a single successful action in the current conversation.

Keep only digests here. A caller must still supply the same conversation, and
the current catalog must still offer the same operation. A restart or cache
miss simply leaves reference resolution to the planner.
"""
from collections import OrderedDict
from dataclasses import dataclass
from hashlib import sha256
from threading import Lock
from time import monotonic

from .hydra_scope import scope_is_generic

_MAX_AGE = 300
_MAX_EXCHANGES = 3
_lock = Lock()
_recent = OrderedDict()


def _digest(text):
    return sha256(" ".join(str(text).split()).encode()).digest()


def _signature(tools, tool):
    matches = [row for row in tools if row.get("id") == tool]
    if len(matches) == 1 and matches[0].get("description"):
        return _digest(matches[0]["description"])


@dataclass(frozen=True)
class Receipt:
    tool: str
    signature: bytes
    exchanges: tuple
    created: float


@dataclass(frozen=True)
class Reference:
    tool: str
    requests: tuple


def begin(platform, scope, origin, turn, history, tools):
    """Only the most recent turn can publish or consume a reference."""
    if not scope or scope_is_generic(scope) or scope.startswith("unknown:"):
        return None, None
    actor = tuple(str(origin.get(k) or "") for k in (
        "person_id", "user_id", "master_user_id", "author_id", "sender_id",
        "dm_user_id", "username", "nick", "user",
    ))
    if platform in {"discord", "irc", "telegram", "matrix"} and not any(actor):
        return None, None
    identity = (platform, scope, actor, origin.get("device_id"), origin.get("session_id"),
                origin.get("conversation_id"))
    key = sha256(repr(identity).encode()).digest()
    with _lock:
        _, receipt = _recent.pop(key, (None, None))
        _recent[key] = (turn, None)
        if len(_recent) > 512:
            _recent.popitem(last=False)
    if (not receipt or monotonic() - receipt.created > _MAX_AGE
            or _signature(tools, receipt.tool) != receipt.signature):
        return key, None
    window = history[-2 * len(receipt.exchanges):]
    if len(window) != 2 * len(receipt.exchanges):
        return key, None
    requests = []
    for i, (question, response) in enumerate(receipt.exchanges):
        user, answer = window[i*2:i*2+2]
        if (user.get("role") != "user" or answer.get("role") != "assistant"
                or _digest(user.get("content")) != question or _digest(answer.get("content")) != response):
            return key, None
        requests.append(user["content"])
    return key, Reference(receipt.tool, tuple(requests))


def remember(key, turn, tools, tool, user, answer, *, previous=None, history=()):
    signature = _signature(tools, tool)
    if key is None or not signature or not user or not answer or len(user) > 260:
        return
    exchanges = []
    if previous:
        if previous.tool != tool or len(previous.requests) >= _MAX_EXCHANGES:
            return
        prior = history[-2 * len(previous.requests):]
        exchanges.extend((_digest(u["content"]), _digest(a["content"])) for u, a in zip(prior[::2], prior[1::2]))
    exchanges.append((_digest(user), _digest(answer)))
    with _lock:
        if _recent.get(key) == (turn, None):
            _recent[key] = (turn, Receipt(tool, signature, tuple(exchanges), monotonic()))
