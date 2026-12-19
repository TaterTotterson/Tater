"""Tater's local text router. It proposes a route but never constructs or runs an action."""
import time

from .agreement import AgreementRouter
from .continuation import Conversation
from .details import DetailCheck
from .intents import limit_support


class TaterRouter(AgreementRouter):
    require_chat_evidence = True

    def __init__(self, root, *, accelerator=None):
        super().__init__(root / "bge", root / "minilm", accelerator=accelerator)
        self.details = DetailCheck(root / "details.npz")
        # The release installer verifies all assets before loading. Older
        # offline lab candidates can still be evaluated without these heads.
        continuations = root / "continuations.npz"
        if continuations.is_file():
            Conversation.attach(continuations, self.primary, self.reviewer)

    async def route(self, **turn):
        started = time.perf_counter()
        result = await super().route(**turn)
        if result["choice"] == "single_tool" and result["confidence"]:
            # Compare the request with the selected capability, not with the
            # entire catalog or previous messages. This can only veto a shortcut.
            descriptions = [row.get("description", "") for row in turn["available_tools"]
                            if row.get("id") == result["tool"]]
            if len(descriptions) != 1 or not str(descriptions[0] or "").strip():
                limit_support(result, 0.)
            else:
                missing = self.details.missing(str(descriptions[0])[:512], turn["current_user_text"])
                if missing:
                    result["missing_details"] = missing
                    limit_support(result, 0.)
        result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 3)
        return result
