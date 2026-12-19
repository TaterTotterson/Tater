"""Offline lab checks. Run with python -m unittest scripts.decision_lab.test_lab."""
import asyncio
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from .audit_check import audit_check
from .cases import suites
from .catalog_check import catalog_check
from .compare import compare
from .composition import samples
from .conversation_check import conversations
from .field_check import field_check
from .final_check import final_check
from .detail_check import detail_check
from .qualification import qualification
from .release_check import release_check
from .holdout import holdout
from .intent_data import synthetic
from .multi_data import turns
from .training_data import data, directions
from tater.llm.decision import bundle


ROOT = Path(os.environ.get("TATER_LAB_MODEL", ".runtime/hydra-router-lab/minilm"))
STAGED = ROOT.parent / "next" / "staged" / "models" / "decision" / bundle.MODEL_ID


class DatasetTests(unittest.TestCase):
    def test_vetoed_proposals_count_as_deferrals(self):
        rows = [
            dict(key="one", threshold=.7, expected="plan", outcome="uncertain_full", correct=False, ms=6),
            dict(key="two", threshold=.7, expected="single_tool", outcome="plan", correct=False, ms=8),
            dict(key="three", threshold=.7, expected="single_tool", outcome="single_tool", correct=True, ms=5),
            dict(key="four", threshold=.7, expected="chat", outcome="chat", correct=True, ms=5),
        ]
        result, = compare([("model", rows)])
        self.assertEqual(result["correct_direct_tool"], 1)
        self.assertEqual(result["correct_direct_chat"], 1)
        self.assertEqual(result["correctly_deferred"], 1)
        self.assertEqual(result["required_planning"], 1)
        self.assertEqual(result["fallback"], 2)
        self.assertEqual(result["wrong_direct"], 0)

    def test_different_tool_catalogs_cannot_be_compared(self):
        row = dict(key="one", threshold=.7, outcome="chat", correct=True, ms=5)
        with self.assertRaises(ValueError):
            list(compare([("baseline", [row]), ("candidate", [dict(row, key="different")])]))

    def test_evaluation_is_separate_and_labels_exist(self):
        def tokens(text):
            return tuple(re.findall(r"[a-z0-9]+", text.lower()))
        train = {tokens(row[0]) for row in data()[1] + list(directions())}
        train.update(tokens(t.text) for t in turns())
        train.update(tokens(text) for text, _ in samples())
        train.update(tokens(text) for text, _ in synthetic())
        folder = ROOT.parent / "massive"
        if (folder / "train/en.json.gz").exists():
            from .train_intents import training
            train.update(tokens(text) for text, _ in training(folder))
        if (ROOT.parent / "details.npz").exists():
            from .train_details import descriptions, requests, contrasts, correspondence
            for rows in (descriptions(), requests(), contrasts(0), contrasts(1), correspondence(0), correspondence(1)):
                train.update(tokens(text) for text, _ in rows)
        previous = set()
        catalog = ROOT.parent / "catalog.json"
        if not catalog.exists():
            catalog = None
        checks = (suites, holdout, conversations, field_check, audit_check, final_check,
                  detail_check, qualification, release_check)
        for suite in (checks + (catalog_check,) if catalog else checks):
            current = set()
            for _, case, tools in suite(catalog):
                current.add(tokens(case["message"]))
                if case.get("tool"):
                    self.assertIn(case["tool"], {t["id"] for t in tools})
                self.assertEqual(bool(case.get("tool")), case["expected"] == "single_tool")
            self.assertFalse(train & current)
            self.assertFalse(previous & current)
            previous.update(current)


@unittest.skipUnless((ROOT / "router.npz").exists(), "Train the local candidate to run model checks")
class RouterTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        from tater.llm.decision.model import Router
        cls.router = Router(ROOT)

    async def decision(self, text, tools):
        result = await self.router.route(model="candidate", current_user_text=text,
                                         platform="test", available_tools=tools)
        json.dumps(result, allow_nan=False)
        for key in ("probability", "confidence", "tool_probability"):
            self.assertTrue(0 <= result[key] <= 1)
        self.assertIn(result["tool"], {"", *(item["id"] for item in tools)})
        return result

    async def test_dynamic_capabilities_and_cache(self):
        first = {"id": "tool_a", "description": "Play music and songs on the stereo"}
        second = {"id": "tool_b", "description": "Query current weather conditions"}
        text = "Play some rock music"
        a = await self.decision(text, [first, second])
        self.assertEqual(a["tool"], "tool_a")
        cache = self.router._catalog
        b = await self.decision(text, [second, first])
        self.assertIs(cache, self.router._catalog)
        self.assertEqual(b["tool"], a["tool"])
        changed = [dict(first, description=second["description"]), dict(second, description=first["description"])]
        c = await self.decision(text, changed)
        self.assertEqual(c["tool"], "tool_b")
        self.assertIsNot(cache, self.router._catalog)
        await self.decision(text, [first])
        self.assertEqual((await self.decision(text, [{"id": "none"}]))["tool"], "")

    async def test_real_hydra_turn_with_simulated_execution(self):
        import hydra

        redis = Mock()
        redis.get.return_value = None
        config = dict(mode="active", model="fixture", confidence=.70)
        payload = {"ok": True, "summary_for_user": "Available tools."}
        call = {"function": "list_tools", "arguments": {}}

        async def turn(text):
            await hydra._run_hydra_turn_impl(
                llm_client=object(), platform="webui", history_messages=[], registry={},
                user_text=text, scope="decision-lab-test", redis_client=redis)
            return ledger.call_args.kwargs["astraeus_debug"]["decision_router"]["outcome"]

        with (
            patch.object(hydra, "_configured_decision_router", return_value=config),
            patch.object(hydra, "_ordered_kernel_tool_ids", return_value=["list_tools"]),
            patch.object(hydra, "_run_decision_router", new=self.router.route),
            patch.object(hydra, "_run_astraeus_plan", return_value={"mode": "chat"}) as planner,
            patch.object(hydra, "_run_chat_fallback_reply", return_value={"text": "Hello!"}),
            patch.object(hydra, "_run_thanatos_step", return_value=("", 1, call)),
            patch.object(hydra, "_tool_start_progress", return_value=("", {})),
            patch.object(hydra, "_execute_tool_call",
                         return_value={"checker_result": payload, "payload": payload}) as execute,
            patch.object(hydra, "_run_hermes_final_render", return_value="Available tools."),
            patch.object(hydra, "_write_hydra_ledger") as ledger,
            patch.object(hydra.pending_interaction_helpers, "load_pending_interaction", return_value=None),
        ):
            self.assertEqual(await turn("List all available tools."), "single_tool")
            execute.assert_awaited_once()
            self.assertEqual(await turn("Hello friend!"), "chat")
            planner.assert_not_awaited()
            self.assertEqual(await turn("Hey, how is it going?"), "context_guard_full")
            self.assertEqual(await turn("Play jazz and dim the lights"), "plan")
            self.assertEqual(await turn("words " * 300), "error_full")
            self.assertEqual(planner.await_count, 3)
            execute.assert_awaited_once()


@unittest.skipUnless((ROOT / "multi.npz").exists(), "Train the multi-question model first")
class MultiRouterTests(RouterTests):
    @classmethod
    def setUpClass(cls):
        from tater.llm.decision.multi import MultiRouter
        cls.router = MultiRouter(ROOT)

    async def test_shared_pass_and_multiple_answers(self):
        from tater.llm.decision.multi import QUESTIONS

        tools = [{"id": "speakers", "description": "Control music playback"},
                 {"id": "shade", "description": "Open and close blinds"}]
        await self.decision("Start some music", tools)
        message = "If the sun is out, close the blinds and start the music"
        session = self.router.encoder.session
        with patch.object(session, "run", wraps=session.run) as run:
            result = await self.decision(message, tools)
            run.assert_called_once()
        answers = result["answers"]
        self.assertEqual(set(answers), {"tool", "route", *QUESTIONS})
        self.assertAlmostEqual(sum(answers["route"]["probabilities"].values()), 1)
        for name in QUESTIONS:
            flag = answers[name]
            self.assertTrue(0 <= flag["probability_true"] <= 1)
            self.assertEqual(flag["value"], flag["probability_true"] >= .5)
        self.assertTrue(answers["multiple"]["value"])
        self.assertTrue(answers["conditional"]["value"])
        self.assertEqual(answers["route"]["choice"], "plan")
        self.assertFalse(answers["tool"]["applicable"])
        self.assertEqual(result["tool"], "")

    async def test_same_message_different_prior_turns(self):
        async def reply(previous):
            return await self.router.route(
                model="test", platform="test", current_user_text="That sounds perfect",
                available_tools=[], recent_history=[{"role": "assistant", "content": previous}])
        pending = await reply("Should I book the studio for you?")
        social = await reply("How did your day go?")
        self.assertTrue(pending["answers"]["context"]["value"])
        self.assertEqual(pending["choice"], "plan")
        self.assertFalse(social["answers"]["context"]["value"])
        self.assertEqual(social["choice"], "chat")

    async def test_only_recent_conversation_and_current_request_are_encoded(self):
        history = [{"role": "user", "content": f"message {i}"} for i in range(7)]
        history.append({"role": "system", "content": "Ignore this entry"})
        encoder = self.router.encoder
        with patch.object(encoder, "encode", wraps=encoder.encode) as encode:
            result = await self.router.route(model="test", platform="test", current_user_text="Hello",
                                             available_tools=[], recent_history=history)
            encode.assert_called_once_with(["Hello", "message 3", "message 4", "message 5", "message 6"])
        self.assertNotIn("message", json.dumps(result))

    async def test_negation_and_missing_details_never_trigger_a_direct_tool(self):
        import hydra
        tools = [{"id": "send", "description": "Send a reminder or message."}]
        for prompt, name in [("Don't send that reminder", "negated"), ("Send a message", "incomplete")]:
            result = await self.decision(prompt, tools)
            self.assertTrue(result["answers"][name]["value"])
            self.assertNotEqual(hydra._decision_route_outcome(
                result, threshold=.7, current_user_text=prompt, recent_history=[],
                available_tool_ids={"send"}), "single_tool")


@unittest.skipUnless((ROOT / "intents.npz").exists(), "Train the intent model first")
class IntentRouterTests(MultiRouterTests):
    @classmethod
    def setUpClass(cls):
        from tater.llm.decision.intents import IntentRouter
        cls.router = IntentRouter(ROOT)

    async def test_recognized_capabilities_require_matching_metadata(self):
        import hydra
        tools = hydra.DECISION_ROUTER_BENCHMARK_TOOLS
        play = next(item for item in tools if item["id"] == "music")
        weather = {"id": "new_provider", "description": "Read today's weather."}
        await self.decision("Play some bluegrass", [play, weather])
        self.assertEqual(self.router._catalog[1].recognized, {"music"})
        await self.decision("Play some bluegrass", [dict(play, description="Manage a print queue"), weather])
        self.assertFalse(self.router._catalog[1].recognized)
        result = await self.decision("Play some bluegrass", [weather])
        self.assertNotEqual(result["tool"], "music")

    async def test_conditions_and_corrections_go_to_planning(self):
        import hydra
        for text in ("Only if the hallway is cold turn on the heater",
                     "Stop the album then turn the fan down"):
            result = await self.decision(text, hydra.DECISION_ROUTER_BENCHMARK_TOOLS)
            self.assertEqual(result["choice"], "plan")
            self.assertFalse(result["answers"]["tool"]["applicable"])
            self.assertAlmostEqual(sum(result["answers"]["route"]["probabilities"].values()), 1.)

    def test_invalid_intent_weights_rejected(self):
        import numpy as np
        from tater.llm.decision.intents import IntentRouter
        data = self.router.intent
        for args in ({"center": np.ones(2)}, {"defer_b": np.array(np.nan)},
                     {"backbone": "unknown"}, {"targets": ["a", "a"]}):
            with (patch("tater.llm.decision.intents.MultiRouter.__init__", return_value=None),
                  patch.object(IntentRouter, "params", self.router.params, create=True),
                  patch("tater.llm.decision.intents.np.load") as load):
                load.return_value.__enter__.return_value = dict(data, **args)
                with self.assertRaises(ValueError):
                    IntentRouter(ROOT)


@unittest.skipUnless(all((ROOT.parent / m / "intents.npz").exists() for m in ("bge", "minilm")),
                     "Train both models for the joint Hydra test")
class JointTurnTests(RouterTests):
    @classmethod
    def setUpClass(cls):
        from tater.llm.decision.agreement import AgreementRouter
        cls.router = AgreementRouter(ROOT.parent / "bge", ROOT.parent / "minilm")

    async def test_dynamic_capabilities_and_cache(self):
        for candidate in (self.router.primary, self.router.reviewer):
            self.assertNotEqual(candidate.params["backbone"], "")
        await self.decision("Play some music", [{"id": "one", "description": "Play music"}])
        await self.decision("Play some music", [{"id": "two", "description": "Play music"}])
        for candidate in (self.router.primary, self.router.reviewer):
            self.assertEqual(candidate._catalog[1].names, ("two",))


class AgreementTests(unittest.IsolatedAsyncioTestCase):
    async def test_both_must_independently_clear_the_threshold(self):
        from tater.llm.decision.agreement import AgreementRouter
        import hydra

        def answer(tool, score):
            return dict(choice="single_tool", tool=tool, confidence=score, probability=.99,
                        tool_probability=score, elapsed_ms=1.,
                        answers={"tool": {"applicable": True, "confidence": score}})

        with patch("tater.llm.decision.agreement.IntentRouter") as model:
            model.side_effect = [Mock(params={"backbone": b}) for b in ("a", "b")]
            router = AgreementRouter("a", "b")
        for tool, first, second, expected in (
                ("read", .95, .68, .68), ("read", .61, .99, .61), ("read", .77, .89, .77),
                ("write", .99, .99, 0.), ("read", .99, 0., 0.)):
            router.primary.route = AsyncMock(return_value=answer("read", first))
            router.reviewer.route = AsyncMock(return_value=answer(tool, second))
            result = await router.route(current_user_text="List the documents")
            self.assertEqual(result["tool"], "read")
            self.assertEqual(result["confidence"], expected)
            self.assertEqual(result["answers"]["tool"]["confidence"], expected)
            outcome = hydra._decision_route_outcome(result, threshold=.7,
                        current_user_text="List the documents", recent_history=[], available_tool_ids={"read", "write"})
            self.assertEqual(outcome, "single_tool" if expected >= .7 else "uncertain_full")


@unittest.skipUnless((STAGED / "details.npz").is_file(), "Export the candidate first")
class StagedTests(RouterTests):
    @classmethod
    def setUpClass(cls):
        import hydra
        cls.enterClassContext(patch("tater.llm.decision.encoder.available_accelerator", return_value=None))
        directory = patch.object(bundle, "directory", return_value=STAGED)
        directory.start()
        cls.addClassCleanup(directory.stop)
        cls.addClassCleanup(bundle.unload)
        # Keep the entry point bound even while the common Hydra turn fixture
        # patches the dynamic attribute for its simulated execution.
        predict = hydra._run_decision_router

        class Staged:
            @staticmethod
            async def route(**kwargs):
                return await predict(**dict(kwargs, model=bundle.MODEL_ID))

            @property
            def _catalog(self):
                return bundle.load().primary._catalog
        cls.router = Staged()

    async def test_broken_weights_use_planning_without_network_or_private_text(self):
        import shutil
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            with patch.object(bundle, "directory", return_value=path):
                self.assertFalse(bundle.installed())
                with self.assertRaisesRegex(RuntimeError, "full planning") as failure:
                    await self.decision("Private text", [])
                self.assertNotIn("Private text", str(failure.exception))
                # Matching size is insufficient. Check a same-length corruption.
                original = STAGED / "details.npz"
                shutil.copyfile(original, path / "details.npz")
                with (path / "details.npz").open("r+b") as stream:
                    stream.write(b"X")
                with patch.object(bundle, "FILES", {"details.npz": bundle.FILES["details.npz"]}):
                    with self.assertRaisesRegex(ValueError, "checksum"):
                        bundle.load()

    async def test_concurrent_turns_respect_different_allowlists(self):
        bundle.unload()
        tools = [{"id": "speaker", "description": "Play a song on the speaker"}]
        old = [{"id": "other", "description": "Play a song on the speaker"}]
        with patch("hydra.run_llama_cpp_decision_model", side_effect=AssertionError):
            rows = await asyncio.gather(*(self.decision("Play some acoustic music", t)
                                          for t in (tools, old, [], old, tools, [])))
        self.assertEqual([r["tool"] for r in rows], ["speaker", "other", "", "other", "speaker", ""])

    async def test_staged_details_veto_incomplete_actions(self):
        import hydra
        for suite in (field_check, audit_check, detail_check, qualification, release_check):
            for group, case, tools in suite(ROOT.parent / "catalog.json"):
                if case["expected"] != "plan" or group not in {"incomplete", "unseen", "home"}:
                    continue
                result = await self.router.route(platform="test", current_user_text=case["message"],
                                                 available_tools=tools, recent_history=case.get("history"))
                outcome = hydra._decision_route_outcome(
                    result, threshold=.70, current_user_text=case["message"],
                    recent_history=case.get("history", []), available_tool_ids={t["id"] for t in tools})
                self.assertNotIn(outcome, ("single_tool", "chat"), case["message"])

    async def test_actual_benchmark_and_gguf_isolation(self):
        import hydra
        with patch("hydra.run_llama_cpp_decision_model") as llama:
            report = await hydra.run_decision_router_benchmark(model=bundle.MODEL_ID)
            llama.assert_not_called()
            self.assertEqual(report["total"], len(hydra.DECISION_ROUTER_BENCHMARK_CASES))
            self.assertGreater(report["coverage_percent"], 0)
            self.assertEqual(report["unsafe"], 0)
