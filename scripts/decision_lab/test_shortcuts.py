"""Offline checks for the full catalog and packaged Tater Dual candidate."""
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from tater.llm.decision import bundle, download
from tater.llm.decision.model import words
from .shortcut_check import all_capabilities, challenge, fresh, lighting

LAB = Path(os.environ.get("TATER_LAB_NEXT", ".runtime/hydra-router-lab/next"))
CATALOG = LAB / "catalog.json"
PACKAGE = Path(os.environ.get("TATER_LAB_PACKAGE", LAB / "hf-v1"))


@unittest.skipUnless(CATALOG.is_file(), "Generate the Shop inventory first")
class Coverage(unittest.TestCase):
    def test_contrast_training_excludes_evaluation_requests(self):
        from .acceptance import acceptance, independent, final_sample
        from .caution_check import cautions
        from .continuation_data import training_rows
        from .shortcut_check import check
        from .train_forms import forms
        from .train_ranking import nearby_capabilities, samples
        from .transfer_check import paired, blind
        catalog = json.loads(CATALOG.read_text())
        seen = {tuple(words(q)) for q, _ in forms(samples(catalog), catalog)}
        seen.update(tuple(words(q)) for rows in training_rows() for q in rows)
        seen.update(tuple(words(q)) for _, q in nearby_capabilities())
        for suite in (check(CATALOG), cautions(CATALOG), paired([]), blind([]),
                      acceptance([]), independent([]), final_sample([])):
            for group, case, _ in suite:
                self.assertFalse(tuple(words(case["message"])) in seen, (group, case["message"]))

    def test_new_tool_examples_are_optional_and_filtered(self):
        from hydra import _decision_capabilities
        allowed = [{"id": "new", "description": "Check the level."}, {"id": "other"}]
        plugin = SimpleNamespace(routing_examples=["Check the reservoir level", "Check the reservoir level",
                                                  "<placeholder> for the query", None],
                                 usage='{"arguments": {"query":"How full is my tank?"}}',
                                 example_calls=[{"arguments": {"request": "Read the gauge for me"}},
                                                {"arguments": "bad"}, "no JSON"])
        actual = _decision_capabilities(allowed, {"new": plugin, "disabled": plugin})
        self.assertEqual([t["id"] for t in actual], ["new", "other"])
        self.assertNotIn("routing_examples", allowed[0])
        self.assertNotIn("routing_examples", actual[1])
        self.assertEqual(actual[0]["routing_examples"], (
            "Check the reservoir level", "How full is my tank?", "Read the gauge for me"))

    def test_transfer_examples_exclude_test_utterances(self):
        from .acceptance import acceptance, independent, final_sample
        from .train_matching import examples, operations, cautions, gate_examples
        from .transfer_check import blind, paired
        from .train_shortcuts import corpus, extra_records
        from .catalog_check import catalog_check
        catalog = json.loads(CATALOG.read_text())
        records = corpus(catalog, LAB.parent / "massive")
        records += list(extra_records(records, catalog))
        refs = [(key, "", items) for key, items in examples(catalog).items()]
        extra = list(gate_examples(refs, records))
        seen = {tuple(words(q)) for q, *_ in records + extra + list(cautions(extra))}
        seen.update(tuple(words(q)) for _, _, items in refs + list(operations()) for q in items)
        for suite in (blind([]), paired([], examples=True), acceptance([]), independent([]),
                      final_sample([]), catalog_check(CATALOG),
                      all_capabilities(CATALOG), fresh(CATALOG), lighting(CATALOG)):
            for _, case, _ in suite:
                self.assertFalse(tuple(words(case["message"])) in seen, case["message"])

    def test_each_tool_has_training_and_evaluation_examples(self):
        from .train_shortcuts import tool_seeds
        catalog = json.loads(CATALOG.read_text())
        ids = {row["id"] for row in catalog}
        self.assertEqual(ids, {key for _, key in tool_seeds(catalog)})
        self.assertEqual(ids, {case["tool"] for _, case, _ in all_capabilities(CATALOG)})
        self.assertTrue(all(row["description"] and row["usage"] for row in catalog))

    def test_no_training_overlap(self):
        from .train_shortcuts import corpus, extra_records
        from .catalog_check import catalog_check
        catalog = json.loads(CATALOG.read_text())
        records = corpus(catalog, LAB.parent / "massive")
        train = {tuple(words(t)) for t, *_ in records + list(extra_records(records, catalog))}
        for suite in (catalog_check, lighting, challenge, fresh, all_capabilities):
            for _, case, _ in suite(CATALOG):
                self.assertNotIn(tuple(words(case["message"])), train)


@unittest.skipUnless((PACKAGE / "config.json").is_file(), "Package the local candidate first")
class Candidate(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        config = json.loads((PACKAGE / "config.json").read_text())
        files = {name: (row["size"], row["sha256"]) for name, row in config["assets"].items()}
        expected = set(bundle.FILES)
        if config["model_id"] != bundle.MODEL_ID and "continuations.npz" not in files:
            expected.remove("continuations.npz")
        if set(files) != expected:
            raise ValueError("Unexpected asset list")
        root = Path(cls.enterClassContext(tempfile.TemporaryDirectory())) / config["model_id"]

        def fetch(name, dest, limit, digest, progress=None, cancel=None):
            data = (PACKAGE / name).read_bytes()
            if len(data) > limit or hashlib.sha256(data).hexdigest() != digest:
                raise ValueError(f"Corrupt test asset: {name}")
            dest.write(data)

        config_hash = hashlib.sha256((PACKAGE / "config.json").read_bytes()).hexdigest()
        cls.enterClassContext(patch.multiple(download, _fetch=fetch, CONFIG_SHA256=config_hash,
                                            FILES=files, ARCHIVE_BYTES=config["bytes"], MODEL_ID=config["model_id"]))
        cls.enterClassContext(patch.multiple(bundle, directory=lambda: root, FILES=files, MODEL_ID=config["model_id"]))
        cls.enterClassContext(patch("tater.llm.decision.encoder.available_accelerator", return_value=None))
        bundle.unload()
        cls.addClassCleanup(bundle.unload)
        download.install(root, bundle.verify, lambda *_: None)
        cls.router = bundle.load()
        cls.tools = json.loads(CATALOG.read_text())

    async def route(self, text, tools):
        import hydra
        result = await self.router.route(available_tools=tools, current_user_text=text,
                                         platform="webui", model=bundle.MODEL_ID)
        outcome = hydra._decision_route_outcome(result, threshold=bundle.CONFIDENCE,
                    current_user_text=text, recent_history=[], available_tool_ids={t["id"] for t in tools})
        return outcome, result["tool"]

    async def test_ranker_weights_and_version(self):
        from tater.llm.decision.ranking import Ranker
        import numpy as np
        self.assertEqual(bundle.status()["version"], bundle.MODEL_ID.removeprefix("tater-dual-"))
        for head in (self.router.primary, self.router.reviewer):
            if head.ranker is None:
                self.assertNotEqual(bundle.MODEL_ID, "tater-dual-v4")
                continue
            for key in ("rank4_w", "quality_w", "opening_effect", "form_w", "lexical"):
                with self.subTest(key=key), self.assertRaises(ValueError):
                    Ranker(dict(head.intent, **{key: np.full_like(head.intent[key], np.nan)}))

    async def test_incomplete_and_missing_operations(self):
        if self.router.primary.ranker is None:
            self.skipTest("Requires v4 operation checks")
        from .acceptance import acceptance, independent, final_sample
        from itertools import chain
        for group, case, tools in chain(acceptance(self.tools), independent(self.tools), final_sample(self.tools)):
            if case["expected"] == "plan":
                with self.subTest(query=case["message"]):
                    outcome, _ = await self.route(case["message"], tools)
                    self.assertNotIn(outcome, ("chat", "single_tool"))

    async def test_capability_refresh_reuses_only_current_metadata(self):
        model = self.router.primary
        if model.matcher is None:
            self.assertFalse(bundle.uses_examples())
            return
        self.assertTrue(bundle.uses_examples())
        entry = ("unseen", "Read a level", ("Show me the water level",))
        first = model.index((entry,))
        self.assertIs(first, model.index((entry,)))
        changed = model.index(((entry[0], entry[1], ("Check the petrol tank",)),))
        self.assertIn("petrol", changed.references.vocabulary[-1])
        self.assertNotIn("water", changed.references.vocabulary[-1])
        self.assertIn("water", first.references.vocabulary[-1])
        self.assertIsNone(model.index(()))
        altered = model.index((("device_control", "Track an incoming shipment", ()),))
        self.assertNotIn("device_control", altered.recognized)

    async def test_disabled_providers_do_not_redirect(self):
        for name in ("comfyui_image_edit", "comfyui_image_video", "premiumize_add_transfer", "weather_forecast"):
            _, case, tools = next(row for row in all_capabilities(CATALOG) if row[1]["tool"] == name)
            available = [row for row in tools if row["id"] != name]
            outcome, _ = await self.route(case["message"], available)
            self.assertNotEqual(outcome, "single_tool", name)

    async def test_standalone_and_dependent_requests(self):
        for text in ("make those red too", "do not turn the office lights on",
                     "turn the lamps off when I leave", "switch on the lamp and play my music",
                     "explain how to turn the study lights on", "request a movie through Overseerr",
                     "I need a countdown but haven't decided how long", "set a timer for my pizza"):
            outcome, _ = await self.route(text, self.tools)
            self.assertNotEqual(outcome, "single_tool", text)

    async def test_independent_commands_after_unrelated_chat(self):
        import hydra
        from .shortcut_check import LIGHTS
        for messages in (
            (), ("Turn the office lights on", "The office lights are on."),
            ("Hi Tater", "Hi! How can I help you today?"),
            ("What is a haiku?", "A short poem with three lines.", "Give me one", "Spring rain taps the leaves."),
            ("What can my office lights do?", "They support color changes.", "Which color?", "Try amber."),
            ("Play jazz", "Playing jazz.", "What is a pelican?", "A large water bird."),
        ):
            history = [{"role": "assistant" if i % 2 else "user", "content": line}
                       for i, line in enumerate(messages)]
            for text in LIGHTS:
                result = await self.router.route(available_tools=self.tools, current_user_text=text,
                    platform="webui", model=bundle.MODEL_ID, recent_history=history)
                outcome = hydra._decision_route_outcome(result, threshold=bundle.CONFIDENCE,
                    current_user_text=text, recent_history=history, available_tool_ids={"device_control"})
                self.assertEqual(outcome, "single_tool", (text, history))
                self.assertFalse(result.get("uses_previous_action"))

    async def test_only_compatible_unambiguous_changes_skip_planning(self):
        import hydra
        from hydra.hydra_continuation import Reference
        cases = (
            ("device_control", "turn the office lights on",
             ("turn them blue", "make them brighter", "a little brighter please", "turn them off"),
             ("Add five minutes to that timer", "turn them blue if the window is open",
              "don't turn them blue", "turn them blue and start music", "make them a different color",
              "turn them blue tomorrow", "do it again", "can I turn them pink myself", "Set it to blue or green")),
            ("voicepe_remote_timer", "Set a timer for five minutes",
             ("Add five minutes to that timer", "Extend it by 2 minutes"),
             ("turn them blue", "add more time to it", "give it some more time")),
            ("music_play", "Play some jazz in the kitchen", ("Play that downstairs instead",),
             ("turn them blue", "play that somewhere else")),
            ("weather_forecast", "Is it raining in Paris?", ("How about tomorrow?",),
             ("Add five minutes to that timer",)),
            ("device_control", "Turn the office lights and kitchen lamps on", (), ("turn them blue",)),
        )
        ids = {case[0] for case in cases}
        tools = [row for row in self.tools if row["id"] in ids]
        for tool, earlier, direct, defer in cases:
            history = [{"role": "user", "content": earlier}, {"role": "assistant", "content": "Done"}]
            for text in (*direct, *defer):
                for verified in (False, True):
                    previous = Reference(tool, (earlier,)) if verified else None
                    result = await self.router.route(available_tools=tools, current_user_text=text, platform="webui",
                        model=bundle.MODEL_ID, recent_history=history, previous_action=previous)
                    outcome = hydra._decision_route_outcome(result, threshold=bundle.CONFIDENCE,
                        current_user_text=text, recent_history=history, available_tool_ids=ids,
                        previous_tool=tool if verified else "")
                    if verified and text in direct:
                        self.assertEqual((outcome, result["tool"]), ("single_tool", tool), text)
                        self.assertTrue(result["uses_previous_action"])
                    else:
                        self.assertNotIn(outcome, ("single_tool", "chat"), (earlier, text, verified))

    async def test_real_hydra_with_simulated_device(self):
        import hydra
        request = "turn the office lights on"
        device = next(t for t in self.tools if t["id"] == "device_control")
        plugin = SimpleNamespace(name=device["id"], platforms=["webui"], usage=device["usage"],
                                 when_to_use=device["description"])
        redis = Mock()
        redis.get.return_value = None
        call = {"name": "device_control", "arguments": {"query": request}}
        client = Mock(chat=AsyncMock(return_value={"message": {"tool_calls": [{"function": call}]}}))
        result = {"ok": True, "summary_for_user": "Confirmed by simulated device"}
        with (
            patch.object(hydra, "_ordered_kernel_tool_ids", return_value=["list_tools"]),
            patch.object(hydra, "_run_astraeus_plan", return_value={"mode": "chat"}) as planner,
            patch.object(hydra, "_tool_start_progress", return_value=("", {})),
            patch.object(hydra, "_run_thanatos_state_update", side_effect=lambda **kw: kw["prior_state"]),
            patch.object(hydra, "_execute_tool_call", return_value={"checker_result": result, "payload": result}) as run,
            patch.object(hydra, "_run_hermes_final_render", return_value="Tested"),
            patch.object(hydra, "_write_hydra_ledger") as ledger,
            patch.object(hydra.pending_interaction_helpers, "load_pending_interaction", return_value=None),
        ):
            history = [{"role": "user", "content": "Hello there"}, {"role": "assistant", "content": "Welcome!"}]

            async def turn(text):
                await hydra._run_hydra_turn_impl(
                    llm_client=object(), llm_clients={"thanatos": client}, platform="webui", user_text=text,
                    history_messages=list(history), scope="routing-test", redis_client=redis,
                    registry={device["id"]: plugin})
                history.extend([{"role": "user", "content": text},
                                {"role": "assistant", "content": ledger.call_args.kwargs["assistant_response"]}])
                return ledger.call_args.kwargs["astraeus_debug"]["decision_router"]

            await turn(request)
            route = ledger.call_args.kwargs["astraeus_debug"]["decision_router"]
            self.assertEqual(route["outcome"], "single_tool", route)
            self.assertEqual(route["tool"], "device_control")
            planner.assert_not_awaited()
            client.chat.assert_awaited_once()
            run.assert_awaited_once()
            self.assertEqual(run.await_args.kwargs["tool_call"]["arguments"]["query"], request)
            for query, resolved in (("turn them blue", "turn the office lights blue"),
                                    ("make them brighter", "brighten the office lights")):
                call["arguments"]["query"] = resolved
                route = await turn(query)
                self.assertEqual(route["outcome"], "single_tool", route)
                self.assertTrue(route["uses_previous_action"])
                planner.assert_not_awaited()
                prompt = client.chat.await_args.kwargs["messages"][-1]["content"]
                self.assertIn(request, prompt)
                self.assertIn("turn them blue", prompt)
                self.assertTrue(prompt.endswith(query))
                self.assertNotIn("Welcome!", prompt)
                self.assertNotIn("Tested", prompt)
                self.assertEqual(run.await_args.kwargs["tool_call"]["arguments"]["query"], resolved)
            self.assertEqual(run.await_count, 3)
