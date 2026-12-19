"""A planned action needs a native call and a result from this turn."""
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import hydra


def native(name, **args):
    return {"message": {"tool_calls": [{"function": {"name": name, "arguments": args}}]}}


def prose():
    return {"message": {"content": "Done! All five devices are off."}}


class ExecutionEvidenceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.redis = Mock()
        self.redis.get.return_value = None
        self.client = Mock()
        self.client.chat = AsyncMock()
        self.tool = SimpleNamespace(
            name="device_control", platforms=["webui"], description="Control devices",
            usage='{"function":"device_control","arguments":{"query":"device instruction"}}',
        )
        self.request = "turn the office lights off"
        self.step = {"id": "1", "intent": "switch off", "nl": self.request, "tool_hint": self.tool.name}
        self.plan = {"mode": "execute", "relation": "standalone", "steps": [self.step]}
        self.guard = Mock(return_value=None)
        self.stream = AsyncMock()
        self.result = {"ok": True, "summary_for_user": "The device confirmed."}
        def replace(name, **kwargs):
            return self.enterContext(patch.object(hydra, name, **kwargs))
        replace("_configured_decision_router", return_value={"mode": "active", "model": "tater-dual-v1", "confidence": .7})
        self.decision = replace("_run_decision_router", return_value={
            "choice": "chat", "probability": .40, "tool_probability": .4, "tool": "",
        })
        replace("_ordered_kernel_tool_ids", return_value=["list_tools"])
        self.planner = replace("_run_astraeus_plan", return_value=self.plan)
        replace("_tool_start_progress", return_value=("", {}))
        replace("_run_thanatos_state_update", side_effect=lambda **kw: kw["prior_state"])
        self.validate = replace("_validate_or_recover_tool_call", wraps=hydra._validate_or_recover_tool_call)
        self.execute = replace("_execute_tool_call", return_value={"checker_result": self.result, "payload": self.result})
        self.render = replace("_run_hermes_final_render", return_value="Confirmed by this turn.")
        self.ledger = replace("_write_hydra_ledger")
        self.enterContext(patch.object(hydra.pending_interaction_helpers, "load_pending_interaction", return_value=None))

    async def turn(self, *replies):
        self.client.chat.side_effect = replies
        return await hydra._run_hydra_turn_impl(
            llm_client=object(), llm_clients={"thanatos":self.client},
            platform="webui", registry={self.tool.name: self.tool},
            history_messages=[{"role": "user", "content": "turn the office lights off"},
                              {"role": "assistant", "content": "Done! All five devices are off."}],
            user_text=self.request, scope="test-action", redis_client=self.redis, admin_guard=self.guard,
            response_callback=self.stream,
        )

    async def test_full_planner_sees_history_but_new_action_starts_clean(self):
        result = await self.turn(native(self.tool.name, query=self.request))
        self.assertEqual(result["status"], "done")
        self.client.chat.assert_awaited_once()
        self.assertIn("five devices", self.planner.await_args.kwargs["history"][-1]["content"])
        first = self.client.chat.await_args.kwargs
        self.assertEqual([t["function"]["name"] for t in first["tools"]], [self.tool.name])
        self.assertNotIn("five devices", str(first["messages"]))
        self.assertEqual([m for m in first["messages"] if m["role"] != "system"],
                         [{"role": "user", "content": self.request}])
        self.validate.assert_awaited_once()
        self.execute.assert_awaited_once()
        self.assertIs(self.execute.await_args.kwargs["admin_guard"], self.guard)
        self.assertEqual(self.execute.await_args.kwargs["tool_call"]["arguments"]["query"], self.request)
        self.assertEqual(self.ledger.call_args.kwargs["thanatos_debug"]["expected_tool"], self.tool.name)
        self.assertEqual(self.ledger.call_args.kwargs["astraeus_debug"]["decision_router"]["outcome"], "uncertain_full")

    async def test_followup_keeps_references_without_replaying_assistant_dialogue(self):
        self.request = "make them blue"
        self.step["nl"] = "set the office lights to blue"
        result = await self.turn(native(self.tool.name, query=self.step["nl"]))
        self.assertEqual(result["status"], "done")
        self.client.chat.assert_awaited_once()
        messages = self.client.chat.await_args.kwargs["messages"]
        self.assertFalse(any(m["role"] == "assistant" for m in messages))
        self.assertIn("turn the office lights off", messages[-1]["content"])
        self.assertTrue(messages[-1]["content"].endswith(self.step["nl"]))

    async def test_planner_marked_modification_can_resolve_a_reference(self):
        self.request = "bedroom instead of office"
        self.plan["relation"] = "modify"
        self.step["nl"] = "turn the bedroom lights off"
        await self.turn(native(self.tool.name, query=self.step["nl"]))
        last = self.client.chat.await_args.kwargs["messages"][-1]["content"]
        self.assertIn("turn the office lights off", last)
        self.assertTrue(last.endswith(self.step["nl"]))

    async def test_prose_cannot_reach_renderer_or_stream(self):
        result = await self.turn(prose())
        self.assertEqual(result["status"], "blocked")
        self.assertIn("No command was sent", result["text"])
        self.client.chat.assert_awaited_once()
        self.render.assert_not_awaited()
        self.stream.assert_not_awaited()
        self.execute.assert_not_awaited()

    async def test_direct_route_cannot_report_success_without_a_call(self):
        self.decision.return_value = {"choice":"single_tool", "tool":"device_control",
                                      "probability":.98, "tool_probability":.99}
        result = await self.turn(prose())
        self.assertEqual(result["status"], "blocked")
        self.assertIn("No command was sent", result["text"])
        self.client.chat.assert_awaited_once()
        self.assertNotIn("five devices", str(self.client.chat.await_args.kwargs["messages"]))
        self.validate.assert_not_awaited()
        self.execute.assert_not_awaited()
        self.render.assert_not_awaited()

    async def test_full_plan_cannot_change_tools(self):
        result = await self.turn(native("list_tools"))
        self.assertEqual(result["status"], "blocked")
        self.execute.assert_not_awaited()
        self.render.assert_not_awaited()

    async def test_prose_from_a_validation_repair_never_counts_as_execution(self):
        self.validate.return_value = {
            "ok": False, "reason": "repair_returned_answer", "repair_used": True,
            "assistant_text": "I turned it off.", "recovery_text_if_blocked": "I turned it off.",
        }
        result = await self.turn(native("device_control", query=self.request))
        self.assertEqual(result["status"], "blocked")
        self.assertIn("No command was sent", result["text"])
        self.execute.assert_not_awaited()
        self.render.assert_not_awaited()

    async def test_malformed_or_multiple_calls_do_not_dispatch(self):
        for calls in ([{"function": {"name": "device_control", "arguments": "{"}}],
                      native("device_control", query=self.request)["message"]["tool_calls"] * 2):
            result = await self.turn({"message": {"tool_calls": calls}})
            self.assertEqual(result["status"], "blocked")
        self.execute.assert_not_awaited()
        self.render.assert_not_awaited()

    async def test_tool_failure_is_never_retried_or_narrated_as_success(self):
        self.result.update(ok=False, summary_for_user="The device is offline.")
        result = await self.turn(native("device_control", query=self.request))
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["text"], "The device is offline.")
        self.client.chat.assert_awaited_once()
        self.execute.assert_awaited_once()
        self.render.assert_not_awaited()

    async def test_earlier_step_success_does_not_count_for_the_next_step(self):
        self.plan["steps"].append(dict(self.step, id="2", nl="turn off the fans"))
        result = await self.turn(native("device_control", query=self.request), prose())
        self.assertEqual(result["status"], "blocked")
        self.assertIn("1 of 2", result["text"])
        self.assertNotIn("five devices", result["text"])
        self.execute.assert_awaited_once()
        self.render.assert_not_awaited()
