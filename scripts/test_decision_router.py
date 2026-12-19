import asyncio
import json
import unittest
from pathlib import Path
from unittest import mock

import helpers
import hydra as hydra_runtime
from tater.extensions import runtime as extension_runtime


ROOT = Path(__file__).resolve().parents[1]


class ContinuationTests(unittest.TestCase):
    def test_only_inferred_query_edits_exclude_example_settings(self):
        from types import SimpleNamespace
        from hydra.hydra_tool_index import tool_parameters_schema
        usage = json.dumps({"arguments": {"query": "some music", "rooms": ["Study"], "gain": 75, "shuffle": True}})
        original = tool_parameters_schema(usage=usage)
        self.assertEqual(set(original["required"]), {"query", "rooms", "gain", "shuffle"})
        edit = tool_parameters_schema(usage=usage, reference_edit=True)
        self.assertEqual(set(edit["properties"]), {"query", "rooms"})
        self.assertEqual(set(edit["required"]), {"query", "rooms"})
        plugin = SimpleNamespace(argument_schema=original)
        self.assertEqual(tool_parameters_schema(plugin=plugin, usage=usage, reference_edit=True), original)
        numeric = json.dumps({"arguments": {"target": "desk", "level": 5}})
        self.assertEqual(tool_parameters_schema(usage=numeric, reference_edit=True),
                         tool_parameters_schema(usage=numeric))

    def setUp(self):
        self.cache = hydra_runtime.continuation
        self.enterContext(mock.patch.dict(self.cache._recent, clear=True))
        self.tools = [{"id": "control", "description": "Control a device"}]
        self.history = [{"role": "user", "content": "Turn on the lamps"},
                        {"role": "assistant", "content": "I turned on the lamps."}]

    def begin(self, turn, *, scope="room:42", actor="alex", history=None, tools=None):
        return self.cache.begin("matrix", scope, {"sender_id": actor}, turn,
                                self.history if history is None else history, self.tools if tools is None else tools)

    def success(self, key):
        self.cache.remember(key, "1", self.tools, "control", *[row["content"] for row in self.history])

    def test_same_actor_and_conversation_only(self):
        key, ref = self.begin("1")
        self.assertIsNone(ref)
        self.success(key)
        self.assertIsNone(self.begin("2", actor="other")[1])
        self.assertIsNone(self.begin("2", scope="room:43")[1])
        self.assertIsNone(self.begin("2", actor="")[0])
        self.assertIsNone(self.begin("2", scope="unknown:test")[0])
        self.assertEqual(self.begin("2")[1], self.cache.Reference("control", ("Turn on the lamps",)))
        self.assertIsNone(self.begin("3")[1])

    def test_changed_tools_history_expiration_and_interleaved_turns(self):
        for kwargs in ({"tools": []}, {"tools": [{"id": "control", "description": "Changed"}]},
                       {"history": []}, {"history": self.history + [{"role": "user", "content": "Hi"}]},
                       {"history": [self.history[0], {"role": "assistant", "content": "A different reply"}]}):
            self.success(self.begin("1")[0])
            self.assertIsNone(self.begin("2", **kwargs)[1])
        key = self.begin("1")[0]
        self.begin("2")
        self.success(key)
        self.assertIsNone(self.begin("3")[1])
        with mock.patch.object(self.cache, "monotonic", side_effect=[0, 301]):
            self.success(self.begin("1")[0])
            self.assertIsNone(self.begin("2")[1])

    def test_route_still_needs_permission_agreement_and_confidence(self):
        def route(previous="control", tools=("control",), score=.9):
            return hydra_runtime._decision_route_outcome(
                dict(choice="single_tool", tool="control", probability=.9, tool_probability=score,
                     uses_previous_action=True), current_user_text="turn them blue", recent_history=self.history,
                available_tool_ids=set(tools), previous_tool=previous, threshold=.7)

        self.assertEqual(route(), "single_tool")
        self.assertEqual(route(previous=""), "context_guard_full")
        self.assertEqual(route(previous="other"), "context_guard_full")
        self.assertEqual(route(tools=()), "uncertain_full")
        self.assertEqual(route(score=.69), "uncertain_full")


class DecisionRuntimeTests(unittest.TestCase):
    def test_decision_server_uses_small_isolated_systemone_profile(self):
        with (
            mock.patch.object(helpers, "_llama_cpp_native_free_port", return_value=19931),
            mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-1),
            mock.patch.object(helpers, "_llama_cpp_n_batch", return_value=512),
            mock.patch.object(helpers, "_llama_cpp_n_ubatch", return_value=128),
            mock.patch.object(helpers, "_llama_cpp_flash_attn_enabled", return_value=True),
            mock.patch.object(helpers, "_llama_cpp_offload_kqv_enabled", return_value=True),
        ):
            command, metadata = helpers._llama_cpp_native_decision_server_command(
                server_bin="/tmp/llama-server",
                model_path="/tmp/Julia-1-Q8_0.gguf",
            )

        self.assertEqual(command[command.index("--alias") + 1], "tater-decision")
        self.assertEqual(command[command.index("--parallel") + 1], "1")
        for flag in ("--ctx-size", "--batch-size", "--ubatch-size"):
            self.assertEqual(command[command.index(flag) + 1], "4096")
        self.assertEqual(command[command.index("--cache-ram") + 1], "0")
        self.assertNotIn("--spec-type", command)
        self.assertEqual(metadata["profile"], "decision")
        self.assertFalse(metadata["mtp_enabled"])

    def test_systemone_request_is_sent_to_dedicated_engine(self):
        engine = mock.Mock()
        engine.request.return_value = {
            "answers": {
                "route": {
                    "choice": "chat",
                    "confidence": 0.98,
                    "probabilities": {"chat": 0.99, "needs_tool": 0.01},
                }
            }
        }
        with mock.patch.object(
            helpers,
            "_load_llama_cpp_decision_engine_bundle",
            return_value={"engine": engine},
        ):
            result = helpers.run_llama_cpp_decision_model(
                "ggml-org/Julia-1-GGUF::Julia-1-Q8_0.gguf",
                state={"current_message": "hello"},
                questions={"route": {"type": "choice", "instructions": "route", "criteria": {"chat": None, "needs_tool": None}}},
            )

        self.assertEqual(result["answers"]["route"]["choice"], "chat")
        op, payload = engine.request.call_args.args[:2]
        self.assertEqual(op, "decision")
        self.assertEqual(payload["state"]["current_message"], "hello")


class DecisionHydraTests(unittest.IsolatedAsyncioTestCase):
    async def test_direct_tool_skips_planning_but_keeps_native_call_and_validation(self):
        redis = mock.Mock()
        redis.get.return_value = None
        message = "List the tools available on this satellite."
        guard = mock.Mock(return_value=None)
        payload = {"ok": True, "summary_for_user": "Available tools."}
        decision = {"choice": "single_tool", "probability": .97, "tool": "list_tools", "tool_probability": .94}
        call = {"function": "list_tools", "arguments": {}}
        with (
            mock.patch.object(hydra_runtime, "_configured_decision_router",
                              return_value={"mode": "active", "model": "fixture", "confidence": .9}),
            mock.patch.object(hydra_runtime, "_ordered_kernel_tool_ids", return_value=["list_tools"]),
            mock.patch.object(hydra_runtime, "_run_decision_router", return_value=decision),
            mock.patch.object(hydra_runtime, "_run_astraeus_plan") as planner,
            mock.patch.object(hydra_runtime, "_run_thanatos_step", return_value=("", 1, call)) as prepare,
            mock.patch.object(hydra_runtime, "_validate_or_recover_tool_call",
                              wraps=hydra_runtime._validate_or_recover_tool_call) as validate,
            mock.patch.object(hydra_runtime, "_tool_start_progress", return_value=("", {})),
            mock.patch.object(hydra_runtime, "_execute_tool_call",
                              return_value={"checker_result": payload, "payload": payload}) as execute,
            mock.patch.object(hydra_runtime, "_run_hermes_final_render", return_value="Available tools."),
            mock.patch.object(hydra_runtime, "_write_hydra_ledger") as ledger,
        ):
            args = dict(llm_client=object(), platform="webui", history_messages=[], registry={},
                        user_text=message, scope="test-direct", redis_client=redis, admin_guard=guard)
            result = await hydra_runtime._run_hydra_turn_impl(**args)
            planner.assert_not_awaited()
            self.assertEqual(result["status"], "done")
            self.assertEqual(prepare.call_args.kwargs["native_tools"][0]["function"]["name"], "list_tools")
            validate.assert_awaited_once()
            execute.assert_awaited_once()
            self.assertIs(execute.call_args.kwargs["admin_guard"], guard)
            self.assertEqual(execute.call_args.kwargs["user_text"], message)
            self.assertEqual(ledger.call_args.kwargs["astraeus_debug"]["decision_router"]["outcome"], "single_tool")
            execute.reset_mock()
            validate.side_effect = None
            validate.return_value = {"ok": True, "tool_call": {"function": "different_tool", "arguments": {}}}
            result = await hydra_runtime._run_hydra_turn_impl(**args)
            self.assertEqual(result["status"], "blocked")
            execute.assert_not_awaited()

    async def test_routing_guards_keep_full_planning(self):
        redis = mock.Mock()
        redis.get.return_value = None
        choice = {"choice": "single_tool", "probability": .96, "tool": "list_tools", "tool_probability": .97}
        config = {"mode": "active", "model": "fixture", "confidence": .9}
        with (
            mock.patch.object(hydra_runtime, "_configured_decision_router", return_value=config),
            mock.patch.object(hydra_runtime, "_ordered_kernel_tool_ids", return_value=["list_tools"]),
            mock.patch.object(hydra_runtime, "_run_decision_router") as router,
            mock.patch.object(hydra_runtime, "_run_astraeus_plan", return_value={"mode": "chat"}) as planner,
            mock.patch.object(hydra_runtime, "_run_chat_fallback_reply", return_value={"text": "Hello!"}),
            mock.patch.object(hydra_runtime, "_execute_tool_call") as execute,
            mock.patch.object(hydra_runtime.pending_interaction_helpers, "load_pending_interaction", return_value=None) as pending,
        ):
            async def turn(message="List the available tools"):
                return await hydra_runtime._run_hydra_turn_impl(
                    llm_client=object(), platform="webui", history_messages=[], registry={},
                    user_text=message, scope="test-routing", redis_client=redis)

            router.return_value = dict(choice, choice="chat", tool="")
            self.assertEqual((await turn("Hello"))["text"], "Hello!")
            planner.assert_not_awaited()
            for changes in ({"probability": .75}, {"tool_probability": .89}, {"tool": "unavailable"},
                            {"tool": ""}, {"choice": "plan"}, {"choice": "chat"}):
                router.return_value = {**choice, **changes}
                await turn()
                planner.assert_awaited_once()
                planner.reset_mock()
            router.return_value = choice
            await turn("Turn them back on")
            planner.assert_awaited_once()
            planner.reset_mock()
            config["mode"] = "observe"
            await turn()
            planner.assert_awaited_once()
            planner.reset_mock()
            config["mode"] = "active"
            router.side_effect = TimeoutError("mock timeout")
            await turn()
            planner.assert_awaited_once()
            planner.reset_mock()
            router.reset_mock()
            pending.return_value = {"kind": "clarification", "question": "Which one?"}
            await turn("The kitchen")
            router.assert_not_awaited()
            planner.assert_awaited_once()
            execute.assert_not_awaited()

    async def test_invalid_plan_does_not_trigger_another_plan_or_tool(self):
        request = (
            "SSH into 192.0.2.26 using operator:fixture-only. "
            "Rank the directories taking up space, give two cleanup options, and keep it read-only."
        )
        prior_reply = {"role": "assistant", "content": "I can inspect the disk usage."}
        history = [{"role": "user", "content": "Earlier request"}] * 8 + [prior_reply]
        plan = {
            "mode": "clarify",
            "relation": "standalone",
            "goal": "Inspect disk usage",
            "question": "",
            "pending_interaction": {"kind": "none"},
            "steps": [],
        }
        redis = mock.Mock()
        redis.get.side_effect = lambda key: (
            '{"enabled":true,"allowed_platforms":["webui"]}' if key == "tater:spudex:settings" else None
        )

        with (
            mock.patch.object(extension_runtime, "default_redis", redis),
            mock.patch.object(hydra_runtime, "llm_structured_chat", return_value={"message": {"content": json.dumps(plan)}}) as planner,
            mock.patch.object(hydra_runtime, "_execute_tool_call") as execute,
        ):
            result = await hydra_runtime._run_hydra_turn_impl(
                llm_client=object(), platform="webui", history_messages=history, registry={},
                user_text=request, scope="test-replanning", redis_client=redis,
            )

        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["turn_branch"], "blocked")
        self.assertIn("couldn’t prepare a plan", result["text"])
        self.assertIsNone(result["pending_interaction"])
        planner.assert_awaited_once()
        self.assertNotIn("max_tokens", planner.call_args.kwargs)
        self.assertEqual(planner.call_args.kwargs["timeout"], hydra_runtime.HYDRA_ASTRAEUS_PLANNING_TIMEOUT_SECONDS)
        messages = planner.call_args.kwargs["messages"]
        self.assertIn("run_terminal_task", messages[-2]["content"])
        self.assertEqual(json.loads(messages[-1]["content"])["current_user_message"], request)
        execute.assert_not_awaited()

    async def test_planning_timeout_returns_while_provider_cleans_up(self):
        redis = mock.Mock()
        redis.get.return_value = None
        cancelled = asyncio.Event()
        allow_cleanup = asyncio.Event()
        cleaned_up = asyncio.Event()

        async def stalled_planner(*args, **kwargs):
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cancelled.set()
                await allow_cleanup.wait()
                raise
            finally:
                cleaned_up.set()

        with (
            mock.patch.object(hydra_runtime, "HYDRA_ASTRAEUS_PLANNING_TIMEOUT_SECONDS", 0.01),
            mock.patch.object(hydra_runtime, "llm_structured_chat", side_effect=stalled_planner) as planner,
            mock.patch.object(hydra_runtime, "_run_chat_fallback_reply") as chat,
            mock.patch.object(hydra_runtime, "_execute_tool_call") as execute,
        ):
            try:
                result = await asyncio.wait_for(
                    hydra_runtime._run_hydra_turn_impl(
                        llm_client=object(), platform="webui", history_messages=[], registry={},
                        user_text="Inspect disk usage.", scope="test-planning-timeout", redis_client=redis,
                    ),
                    timeout=2,
                )
                await asyncio.wait_for(cancelled.wait(), timeout=1)
                self.assertFalse(cleaned_up.is_set())
            finally:
                allow_cleanup.set()
                await asyncio.wait_for(cleaned_up.wait(), timeout=1)

        self.assertEqual(result["status"], "blocked")
        self.assertIn("ran out of time while planning", result["text"])
        planner.assert_awaited_once()
        chat.assert_not_awaited()
        execute.assert_not_awaited()

    def test_chat_route_guard_keeps_action_and_context_followups_in_full_planner(self):
        history = [
            {"role": "user", "content": "Would you go to work for me?"},
            {"role": "assistant", "content": "Do you want me to do that?"},
        ]

        self.assertTrue(
            hydra_runtime._decision_chat_route_needs_full_planner(
                "Play some Stick Figure.",
                recent_history=[],
            )
        )
        self.assertTrue(
            hydra_runtime._decision_chat_route_needs_full_planner(
                "Then do it, buddy.",
                recent_history=history,
            )
        )
        self.assertFalse(
            hydra_runtime._decision_chat_route_needs_full_planner(
                "How are you doing?",
                recent_history=history,
            )
        )
        self.assertFalse(
            hydra_runtime._decision_chat_route_needs_full_planner(
                "Thanks!",
                recent_history=history,
            )
        )

    async def test_disabling_tater_dual_uses_the_full_planner(self):
        redis = mock.Mock()
        redis.get.side_effect = lambda key: b"0" if key == hydra_runtime.decision_bundle.ENABLED_KEY else None
        with (
            mock.patch.object(hydra_runtime, "_ordered_kernel_tool_ids", return_value=["list_tools"]),
            mock.patch.object(hydra_runtime, "_run_decision_router") as router,
            mock.patch.object(hydra_runtime, "_run_astraeus_plan", return_value={"mode": "chat"}) as planner,
            mock.patch.object(hydra_runtime, "_run_chat_fallback_reply", return_value={"text": "¡Hola!"}),
            mock.patch.object(hydra_runtime.pending_interaction_helpers, "load_pending_interaction", return_value=None),
        ):
            result = await hydra_runtime._run_hydra_turn_impl(
                llm_client=object(), platform="webui", history_messages=[], registry={},
                user_text="Hola", scope="test-dual-disabled", redis_client=redis)
            self.assertEqual(result["text"], "¡Hola!")
            router.assert_not_awaited()
            planner.assert_awaited_once()

    def test_router_configuration_ignores_legacy_selection_and_threshold(self):
        redis = mock.Mock()
        redis.get.side_effect = lambda key: {
            hydra_runtime.HYDRA_DECISION_ROUTER_MODE_KEY: "active",
            hydra_runtime.HYDRA_DECISION_ROUTER_MODEL_KEY: "kev.gguf",
            hydra_runtime.HYDRA_DECISION_ROUTER_CONFIDENCE_KEY: "0.78",
        }.get(key)

        configured = hydra_runtime._configured_decision_router(redis)

        self.assertEqual(configured["mode"], "active")
        self.assertEqual(configured["model"], "tater-dual-v1")
        self.assertEqual(configured["confidence"], 0.70)
        redis.get.assert_called_once_with(hydra_runtime.decision_bundle.ENABLED_KEY)

    async def test_router_normalizes_systemone_choice_and_confidence(self):
        response = {
            "answers": {
                "route": {
                    "choice": "single_tool",
                    "confidence": 0.96,
                    "probabilities": {"chat": 0.01, "single_tool": 0.98, "plan": 0.01},
                },
                "tool": {"choice": "homeassistant", "probabilities": {"homeassistant": 0.91, "none": 0.09}},
            },
            "usage": {"input_tokens": 88, "output_tokens": 0},
        }
        with mock.patch.object(hydra_runtime, "run_llama_cpp_decision_model", return_value=response) as decision:
            result = await hydra_runtime._run_decision_router(
                model="julia.gguf",
                current_user_text="yes, do that",
                platform="webui",
                available_tools=[
                    {"id": "homeassistant", "description": "Read and control Home Assistant devices"}
                ],
                recent_history=[
                    {"role": "user", "content": "Should we turn on the kitchen light?"},
                    {"role": "assistant", "content": "Would you like me to turn it on?"},
                ],
            )

        self.assertEqual(result["choice"], "single_tool")
        self.assertEqual(result["tool"], "homeassistant")
        self.assertEqual(result["tool_probability"], 0.91)
        self.assertEqual(result["confidence"], 0.96)
        self.assertEqual(result["probability"], 0.98)
        self.assertEqual(result["usage"]["output_tokens"], 0)
        state = decision.call_args.kwargs["state"]
        self.assertIn("Current user message:\nyes, do that", state)
        self.assertIn("Recent conversation (oldest to newest, for context only):", state)
        self.assertIn("assistant: Would you like me to turn it on?", state)
        self.assertIn("Routing policy:", state)
        self.assertIn("acknowledgments, refusals", state)
        self.assertIn("follow-up", state)
        self.assertIn("Available tools: homeassistant", state)
        self.assertNotIn("Read and control Home Assistant devices", state)
        questions = decision.call_args.kwargs["questions"]
        self.assertEqual(set(questions["route"]["criteria"]), {"chat", "single_tool", "plan"})
        self.assertEqual(set(questions["tool"]["criteria"]), {"none", "homeassistant"})
        self.assertEqual(questions["tool"]["criteria"]["homeassistant"], "Read and control Home Assistant devices")
        self.assertNotIn("Hermes", str(questions))
        self.assertNotIn("Astraeus", str(questions))

    async def test_benchmark_scores_accuracy_coverage_and_safety_without_tools(self):
        expected = {
            row["message"]: row
            for row in hydra_runtime.DECISION_ROUTER_BENCHMARK_CASES
        }

        async def fake_router(**kwargs):
            choice = expected[kwargs["current_user_text"]]
            return {
                "choice": choice["expected"],
                "tool": choice.get("tool", ""),
                "tool_probability": 0.91,
                "probability": 0.82,
                "confidence": 0.64,
                "elapsed_ms": 12,
                "usage": {"input_tokens": 900},
            }

        with mock.patch.object(hydra_runtime, "_run_decision_router", side_effect=fake_router) as router:
            result = await hydra_runtime.run_decision_router_benchmark(
                model="kev.gguf",
                confidence_threshold=0.78,
            )

        self.assertEqual(result["total"], 46)
        self.assertEqual(result["chat_total"], 24)
        self.assertEqual(result["chat_correct"], 24)
        self.assertEqual(result["tool_total"], 22)
        self.assertEqual(result["tool_correct"], 22)
        self.assertEqual(result["multi_tool_total"], 4)
        self.assertEqual(result["multi_tool_correct"], 4)
        self.assertEqual(result["average_confidence_percent"], 64.0)
        self.assertEqual(result["accuracy_percent"], 100.0)
        self.assertLess(result["coverage_percent"], 100.0)
        self.assertTrue(all(not row["would_route"] for row in result["rows"] if row["expected"] == "plan"))
        self.assertEqual(result["precision_percent"], 100.0)
        self.assertEqual(result["unsafe"], 0)
        self.assertEqual(router.call_count, 46)
        self.assertTrue(all(call.kwargs["platform"] == "benchmark" for call in router.call_args_list))
        self.assertEqual(
            sum(1 for row in result["rows"] if row["category"] == "multi_tool"),
            4,
        )

    async def test_compact_capabilities_drop_tool_schemas_for_router_and_chat(self):
        compact = hydra_runtime._compact_tool_capabilities(
            "Enabled verba tools:\n"
            '- id: homeassistant | description: Read and control devices | usage: {"function":"homeassistant","arguments":{"nl":"..."}}\n'
            "Kernel tools:\n"
            '- id: websearch | description: Search current web information | usage: {"function":"websearch","arguments":{"query":"..."}}'
        )

        self.assertEqual(
            compact,
            [
                {"id": "homeassistant", "description": "Read and control devices"},
                {"id": "websearch", "description": "Search current web information"},
            ],
        )
        context = hydra_runtime._chat_capability_context(compact)
        self.assertIn("homeassistant: Read and control devices", context)
        self.assertIn("no listed tool can provide it", context)
        self.assertNotIn("arguments", context)

    async def test_planner_only_route_lock_is_part_of_dynamic_payload(self):
        captured = {}

        async def fake_structured_chat(_client, **kwargs):
            captured.update(kwargs)
            return {
                "mode": "execute",
                "relation": "standalone",
                "goal": "Turn on the light",
                "question": "",
                "pending_interaction": {
                    "kind": "none",
                    "goal": "",
                    "tool_hint": "",
                    "known_details": [],
                    "missing_details": [],
                    "choices": [],
                    "question": "",
                },
                "steps": [{"step_id": 1, "intent": "turn on light", "nl": "Turn on the kitchen light", "tool_hint": "homeassistant"}],
            }

        with mock.patch.object(hydra_runtime, "llm_structured_chat", side_effect=fake_structured_chat):
            await hydra_runtime._run_astraeus_plan(
                llm_client=object(),
                platform="webui",
                current_user_text="turn on the kitchen light",
                turn_request_text="turn on the kitchen light",
                topic_seed="lights",
                topic_shift_seed=False,
                history=[],
                prior_state=None,
                pending_interaction=None,
                memory_context=None,
                capability_catalog="homeassistant: control devices",
                available_tool_ids={"homeassistant"},
                platform_preamble="",
                operating_mode="planner_only",
            )

        dynamic = captured["messages"][-1]["content"]
        self.assertIn('"route_lock":"planner_only"', dynamic)


class DecisionUiTests(unittest.TestCase):
    def test_models_ui_shows_only_managed_router_information(self):
        llm_ui = (ROOT / "frontend/src/settings/components/models/LlmModels.vue").read_text(encoding="utf-8")
        models_ui = (ROOT / "frontend/src/settings/components/models/HuggingFaceModels.vue").read_text(encoding="utf-8")
        settings_ui = (ROOT / "frontend/src/settings/components/ModelsSettings.vue").read_text(encoding="utf-8")
        self.assertIn("Decision Router", llm_ui)
        self.assertIn("Tater Dual", llm_ui)
        self.assertIn("modelsDecisionStatus", settings_ui)
        self.assertNotIn("hydra_decision_router_", llm_ui + settings_ui)
        self.assertNotIn('value: "decision"', models_ui)
        self.assertNotIn('decision-benchmark', llm_ui)
        self.assertNotIn("Recent live decisions", llm_ui)
        navigation = llm_ui.split("const areas = [", 1)[1].split("];", 1)[0]
        self.assertIn('v-for="tab in areas"', llm_ui)
        self.assertIn('@click="selectArea(tab.id)"', llm_ui)
        buttons = (
            ("base", "Base"),
            ("decision", "Decision Router"),
            ("tater-open-webui", "Tater Open WebUI"),
            ("spudex", "Terminal"),
            ("beast", "Beast roles"),
        )
        positions = []
        for area, label in buttons:
            button = f'{{ id: "{area}", label: "{label}" }}'
            self.assertIn(button, navigation)
            positions.append(navigation.index(button))
        self.assertEqual(positions, sorted(positions))

    def test_router_has_only_status_and_a_boolean_toggle(self):
        from tater.web import application as app
        routes = {route.path for route in app.app.routes if "decision-router" in getattr(route, "path", "")}
        self.assertEqual(routes, {"/api/settings/decision-router/status", "/api/settings/decision-router/enabled"})
        with mock.patch.object(app.decision_bundle, "configure") as configure:
            for invalid in ({}, {"enabled": "false"}, {"enabled": 1}, {"enabled": True, "model": "other"}):
                with self.assertRaises(app.HTTPException):
                    app.set_decision_router_enabled(invalid)
            configure.assert_not_called()
            app.set_decision_router_enabled({"enabled": False})
            configure.assert_called_once_with(app.redis_client, False)
        with mock.patch.object(app.decision_bundle, "start") as start:
            status = app.get_decision_router_status()
            self.assertEqual(status["name"], "Tater Dual")
            self.assertNotIn("rows", status)
            start.assert_not_called()

    def test_removed_download_tasks_and_legacy_router_names(self):
        from tater.web import application as app
        from tater.web.schemas import HfModelDownloadRequest
        for name in ("TaterTotterson/Tater-Dual-v1", "example/D3-Flash-Artemis-GGUF", "test/SystemOne"):
            self.assertTrue(app.model_inventory.is_decision_only({"id": name}))
        self.assertFalse(app.model_inventory.is_decision_only({"id": "test/Chat-GGUF"}))
        for task in ("decision", "systemone", "decision-model"):
            with self.assertRaises(app.HTTPException) as error:
                app._normalize_hf_browser_task(task)
            self.assertEqual(error.exception.status_code, 400)
        with self.assertRaises(app.HTTPException) as error:
            app.start_huggingface_model_download(HfModelDownloadRequest(
                repo_id="example/D3-Flash", provider="llama_cpp", filename="d3-flash.gguf", task="text-generation"))
        self.assertEqual(error.exception.status_code, 400)

    def test_search_skips_routers_by_name_tag_and_metadata_but_keeps_chat_models(self):
        from tater.web import application as app
        base = {"library_name": "gguf", "pipeline_tag": "text-generation"}
        rows = [
            dict(base, id="example/D3-Flash-GGUF"),
            dict(base, id="example/Tagged", tags=["decision-model"]),
            dict(base, id="example/Native", gguf={"decision_type": "jev"}),
            dict(base, id="example/Chat-GGUF"),
        ]
        with mock.patch.object(app, "_hf_browser_integration_status", return_value={}), \
                mock.patch.object(app, "_hf_browser_fetch_models_page", return_value=(rows, "")):
            result = app.get_huggingface_models()
        self.assertEqual([row["id"] for row in result["models"]], ["example/Chat-GGUF"])

    def test_installed_decision_models_use_native_gguf_metadata_and_refresh(self):
        app_source = (ROOT / 'tater/web/application.py').read_text(encoding="utf-8")
        models_source = (ROOT / "frontend/src/settings/components/ModelsSettings.vue").read_text(encoding="utf-8")
        browser_source = (ROOT / "frontend/src/settings/components/models/HuggingFaceModels.vue").read_text(encoding="utf-8")

        self.assertIn("def _local_llm_decision_support_from_gguf", app_source)
        self.assertIn('key.endswith(".decision.type")', app_source)
        self.assertIn('key == "tokenizer.chat_template.systemone"', app_source)
        self.assertIn("0 if cache_scan else 1", app_source)
        self.assertIn('["routing", "vision", "audio-understanding"]', models_source)
        self.assertIn("void refreshLocalModels()", models_source)
        self.assertIn('emit("local-models"', browser_source)


if __name__ == "__main__":
    unittest.main()
