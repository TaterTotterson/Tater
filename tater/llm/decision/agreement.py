"""Optional second opinion. Only the primary router may propose a route."""
from .intents import IntentRouter, limit_support


class AgreementRouter:
    require_chat_evidence = False

    def __init__(self, primary, reviewer, *, accelerator=None):
        self.primary = IntentRouter(primary, accelerator=accelerator)
        self.reviewer = IntentRouter(reviewer, accelerator=accelerator)
        if self.primary.params["backbone"] == self.reviewer.params["backbone"]:
            raise ValueError("Use distinct encoders for an agreement check")

    async def route(self, **turn):
        result = await self.primary.route(**turn)
        if result["choice"] == "plan" or not result["confidence"]:
            return result
        other = await self.reviewer.route(**turn)
        # Both must name the same action. Neither can lift a veto, override the
        # primary, or raise its confidence. Retain the primary's eight answers.
        same = (result["choice"], result["tool"]) == (other["choice"], other["tool"])
        same = same and result.get("reference_group") == other.get("reference_group")
        if self.require_chat_evidence and result["choice"] == "chat":
            same = same and all(r["answers"]["chat"]["value"] for r in (result, other))
        support = other["confidence"] if same else 0.
        result["elapsed_ms"] = round(result["elapsed_ms"] + other["elapsed_ms"], 3)
        return limit_support(result, support)
