import asyncio
import json
import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import helpers
import hydra as hydra_runtime
from hydra import hydra_tool_index
from hydra import hydra_prompts
from hydra import hydra_ledger
from hydra import hydra_doer_state
from hydra import hydra_pending_interaction


def _local_result(text: str = "ok"):
    return {
        "model": "test-model",
        "message": {"role": "assistant", "content": text},
        "_usage": {
            "prompt_tokens": 2,
            "completion_tokens": 1,
            "total_tokens": 3,
        },
        "_timing": {
            "prompt_elapsed": 0.01,
            "completion_elapsed": 0.01,
            "speed_basis": "test",
        },
    }


class StructuredChatCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_tool_arguments_are_normalized_as_json_content(self):
        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, *, messages, **kwargs):
                self.calls.append((messages, kwargs))
                name = kwargs["tools"][0]["function"]["name"]
                return {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": name, "arguments": {"choice": "alpha"}},
                            }
                        ],
                    }
                }

        client = Client()
        response = await helpers.llm_structured_chat(
            client,
            messages=[{"role": "system", "content": "Choose alpha or beta and return JSON."}],
            schema={
                "type": "object",
                "properties": {"choice": {"type": "string", "enum": ["alpha", "beta"]}},
                "required": ["choice"],
            },
            function_name="submit_choice",
        )

        self.assertEqual(json.loads(response["message"]["content"]), {"choice": "alpha"})
        self.assertEqual(response["_structured_output_mode"], "native_tool")
        self.assertEqual(len(client.calls), 1)
        self.assertIn("Native structured-output mode", client.calls[0][0][0]["content"])
        self.assertEqual(client.calls[0][1]["tool_choice"], "required")

    async def test_invalid_call_is_corrected_once_without_echoing_model_data(self):
        def reply(count):
            return {"message": {"tool_calls": [{"function": {
                "name": "submit_count", "arguments": {"count": count},
            }}]}}

        client = mock.AsyncMock()
        client.chat.side_effect = [reply("private-value"), reply(7)]
        messages = [{"role": "system", "content": "Count items."}, {"role": "user", "content": "private-input"}]
        schema = {"type": "object", "properties": {"count": {"type": "integer"}}, "required": ["count"]}
        with self.assertLogs(helpers.logger, level="WARNING") as logs:
            result = await helpers.llm_structured_chat(
                client, messages=messages, schema=schema, function_name="submit_count", timeout=10,
                tool_choice="none", tools=[{"type": "other"}], parallel_tool_calls=True,
            )
        self.assertEqual(json.loads(result["message"]["content"]), {"count": 7})
        first, second = [item.kwargs for item in client.chat.await_args_list]
        for call in (first, second):
            self.assertEqual(call["tool_choice"], "required")
            self.assertEqual(call["tools"][0]["function"]["parameters"], schema)
            self.assertEqual(len(call["tools"]), 1)
            self.assertNotIn("parallel_tool_calls", call)
            self.assertEqual(call["messages"][-1], messages[-1])
        self.assertLessEqual(second["timeout"], first["timeout"])
        self.assertNotIn("invalid field", first["messages"][0]["content"])
        self.assertIn("invalid field count", second["messages"][0]["content"])
        self.assertNotIn("private-value", str(second))
        self.assertEqual(messages[0]["content"], "Count items.")
        self.assertIn("invalid field count", str(logs.output))
        self.assertNotIn("private", str(logs.output))

    async def test_unsupported_required_choice_keeps_tools_and_validation(self):
        client = mock.AsyncMock()
        client.chat.side_effect = [
            ValueError("tool_choice required is not supported"),
            {"message": {"content": '{"value": "untrusted"}'}},
            {"message": {"tool_calls": [{"function": {"name": "submit_test", "arguments": {"value": 4}}}]}},
        ]
        result = await helpers.llm_structured_chat(client, messages=[], function_name="submit_test")
        self.assertEqual(json.loads(result["message"]["content"]), {"value": 4})
        initial, fallback, correction = [call.kwargs for call in client.chat.await_args_list]
        self.assertEqual(initial["tool_choice"], "required")
        for call in (fallback, correction):
            self.assertNotIn("tool_choice", call)
            self.assertEqual(call["tools"], initial["tools"])
        self.assertIn("missing native tool call", correction["messages"][0]["content"])

    async def test_explicit_opt_out_and_transport_failure_do_not_trigger_prompt_fallback(self):
        client = mock.AsyncMock()
        client.supports_required_tool_choice = False
        client.chat.side_effect = TimeoutError("provider timeout")
        with self.assertRaises(TimeoutError):
            await helpers.llm_structured_chat(client, messages=[])
        client.chat.assert_awaited_once()
        self.assertNotIn("tool_choice", client.chat.await_args.kwargs)
        self.assertIn("tools", client.chat.await_args.kwargs)

    async def test_provider_tool_rejection_fails_without_prompt_retry(self):
        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, *, messages, **kwargs):
                self.calls.append((messages, kwargs))
                raise TypeError("tools unsupported")

        client = Client()
        with self.assertRaisesRegex(TypeError, "tools unsupported"):
            await helpers.llm_structured_chat(
                client,
                messages=[{"role": "system", "content": "unused legacy prompt"}],
                native_system_prompt="Decide whether the operation succeeded.",
                schema={
                    "type": "object",
                    "properties": {"ok": {"type": "boolean"}},
                    "required": ["ok"],
                    "additionalProperties": False,
                },
            )

        self.assertEqual(len(client.calls), 1)
        self.assertIn("Decide whether the operation succeeded.", client.calls[0][0][0]["content"])
        self.assertIn("tools", client.calls[0][1])

    async def test_native_attempt_rejects_text_json_without_tool_call(self):
        class Client:
            def __init__(self):
                self.call_count = 0

            async def chat(self, **_kwargs):
                self.call_count += 1
                return {"message": {"role": "assistant", "content": 'Result: {"value":7}'}}

        client = Client()
        with self.assertRaisesRegex(ValueError, "did not match the supplied schema"):
            await helpers.llm_structured_chat(client, messages=[])

        self.assertEqual(client.call_count, 2)

    async def test_schema_mismatch_fails_after_one_native_correction(self):
        class Client:
            def __init__(self):
                self.call_count = 0

            async def chat(self, **kwargs):
                self.call_count += 1
                function = {"name": "submit_structured_output", "arguments": {"count": "wrong"}}
                return {"message": {"tool_calls": [{"function": function}]}}

        client = Client()
        with self.assertRaisesRegex(ValueError, "did not match the supplied schema"):
            await helpers.llm_structured_chat(
                client,
                messages=[],
                schema={
                    "type": "object",
                    "properties": {"count": {"type": "integer"}},
                    "required": ["count"],
                },
            )

        self.assertEqual(client.call_count, 2)

    async def test_schema_diagnostics_only_identify_declared_fields(self):
        schema = {
            "type": "object",
            "properties": {"count": {"type": "integer"}},
            "required": ["count"],
            "additionalProperties": False,
        }
        for name, args, issue in (
            (None, {}, "missing native tool call"),
            ("private-name", {}, "unexpected function"),
            ("submit_count", {}, "missing required field count"),
            ("submit_count", {"count": "private-value"}, "invalid field count"),
            ("submit_count", {"count": 1, "private-key": 2}, "unexpected field"),
        ):
            with self.subTest(issue=issue):
                calls = [{"function": {"name": name, "arguments": args}}] if name else []
                client = mock.AsyncMock()
                client.chat.return_value = {"message": {"content": "private-text", "tool_calls": calls}}
                with self.assertRaises(helpers.StructuredOutputError) as caught:
                    await helpers.llm_structured_chat(
                        client, messages=[], schema=schema, function_name="submit_count",
                    )
                self.assertEqual(caught.exception.schema_issue, issue)
                self.assertNotIn("private", str(caught.exception))
                self.assertEqual(client.chat.await_count, 2)
                self.assertNotIn("private", str(client.chat.await_args.kwargs))

    async def test_ambiguous_or_nonfinite_results_are_rejected(self):
        schema = {"type": "object", "properties": {"score": {"type": "number"}}, "required": ["score"]}
        for values, reason in (([1, 2], "multiple tool calls"), ([float("nan")], "invalid field score")):
            calls = [{"function": {"name": "score", "arguments": {"score": value}}} for value in values]
            client = mock.AsyncMock()
            client.chat.return_value = {"message": {"tool_calls": calls}}
            with self.assertRaises(helpers.StructuredOutputError) as caught:
                await helpers.llm_structured_chat(client, messages=[], schema=schema, function_name="score")
            self.assertEqual(caught.exception.schema_issue, reason)
            self.assertEqual(client.chat.await_count, 2)

    async def test_malformed_arguments_cannot_pass_as_an_empty_object(self):
        def response(arguments):
            return {"message": {"tool_calls": [{"function": {"name": "plan", "arguments": arguments}}]}}

        for invalid in ('{"private":', '["private"]', 'null'):
            with self.subTest(invalid=invalid), self.assertLogs(helpers.logger, "WARNING") as logs:
                client = mock.AsyncMock()
                client.chat.side_effect = [response(invalid), response('{}')]
                result = await helpers.llm_structured_chat(client, messages=[], function_name="plan")
                self.assertEqual(client.chat.await_count, 2)
                self.assertEqual(json.loads(result["message"]["content"]), {})
                self.assertNotIn("private", str(logs.output))
                self.assertNotIn("private", str(client.chat.await_args.kwargs))

    def test_schema_validator_supports_nullable_and_any_of_types(self):
        schema = {
            "type": "object",
            "properties": {
                "seconds": {"type": ["integer", "null"]},
                "preference": {
                    "anyOf": [
                        {"type": "string", "enum": ["artist", "track"]},
                        {"type": "null"},
                    ]
                },
            },
            "required": ["seconds", "preference"],
            "additionalProperties": False,
        }
        self.assertTrue(helpers._structured_output_matches_schema({"seconds": None, "preference": "artist"}, schema))
        self.assertTrue(helpers._structured_output_matches_schema({"seconds": 90, "preference": None}, schema))
        self.assertFalse(helpers._structured_output_matches_schema({"seconds": "90", "preference": None}, schema))
        self.assertFalse(helpers._structured_output_matches_schema({"seconds": 90, "preference": "album"}, schema))


class PendingInteractionStateTests(unittest.TestCase):
    class Redis:
        def __init__(self):
            self.values = {}
            self.ttls = {}

        def set(self, key, value, *, ex=None):
            self.values[key] = value
            self.ttls[key] = ex

        def get(self, key):
            return self.values.get(key)

        def delete(self, key):
            self.values.pop(key, None)

    @staticmethod
    def interaction():
        return {
            "kind": "clarification",
            "goal": "Play music for the user",
            "tool_hint": "play_music",
            "known_details": ["music playback requested"],
            "missing_details": ["artist"],
            "choices": ["Stick Figure", "Martin O'Donnell"],
            "question": "Which artist would you like?",
        }

    def test_pending_interaction_is_scoped_persisted_and_cleared(self):
        redis = self.Redis()
        saved = hydra_pending_interaction.save_pending_interaction(
            redis,
            platform="voice_core",
            scope="session:one",
            interaction=self.interaction(),
            available_tool_ids={"play_music"},
            source_turn_id="turn-1",
        )

        self.assertEqual(saved["source_turn_id"], "turn-1")
        loaded = hydra_pending_interaction.load_pending_interaction(
            redis,
            platform="voice_core",
            scope="session:one",
            available_tool_ids={"play_music"},
        )
        self.assertEqual(loaded["missing_details"], ["artist"])
        self.assertGreaterEqual(next(iter(redis.ttls.values())), 60)

        hydra_pending_interaction.clear_pending_interaction(
            redis,
            platform="voice_core",
            scope="session:one",
        )
        self.assertIsNone(
            hydra_pending_interaction.load_pending_interaction(
                redis,
                platform="voice_core",
                scope="session:one",
                available_tool_ids={"play_music"},
            )
        )

    def test_branch_resolution_uses_structured_relation_and_execution_state(self):
        pending = self.interaction()
        branch, interaction = hydra_pending_interaction.resolve_turn_branch(
            planned_mode="chat",
            relation="confirm",
            has_executable_steps=False,
            current_interaction=pending,
            next_interaction=None,
        )
        self.assertEqual(branch, "clarify")
        self.assertEqual(interaction, pending)

        branch, interaction = hydra_pending_interaction.resolve_turn_branch(
            planned_mode="execute",
            relation="provide_details",
            has_executable_steps=True,
            current_interaction=pending,
            next_interaction=None,
        )
        self.assertEqual(branch, "execute")
        self.assertIsNone(interaction)

        branch, interaction = hydra_pending_interaction.resolve_turn_branch(
            planned_mode="chat",
            relation="reject",
            has_executable_steps=False,
            current_interaction=pending,
            next_interaction=None,
        )
        self.assertEqual(branch, "reject")
        self.assertIsNone(interaction)

        offered = dict(pending)
        offered["kind"] = "action_offer"
        branch, interaction = hydra_pending_interaction.resolve_turn_branch(
            planned_mode="chat",
            relation="standalone",
            has_executable_steps=False,
            current_interaction=None,
            next_interaction=offered,
        )
        self.assertEqual(branch, "chat")
        self.assertEqual(interaction, offered)

    def test_clarification_is_rendered_from_structured_fields(self):
        self.assertEqual(
            hydra_pending_interaction.clarification_text(self.interaction()),
            "Which artist would you like: Stick Figure or Martin O'Donnell?",
        )

    def test_pending_interaction_rejects_unavailable_tool(self):
        self.assertIsNone(
            hydra_pending_interaction.normalize_pending_interaction(
                self.interaction(),
                available_tool_ids=set(),
            )
        )


class LocalLlmSchedulerTests(unittest.TestCase):
    def test_spudlet_context_overrides_webui_label_and_tracks_queue_state(self):
        with (
            mock.patch.object(
                helpers,
                "_infer_llm_call_origin",
                return_value={
                    "kind": "webui",
                    "source": "webui",
                    "module": "tateros_app",
                    "path": "tateros_app.py",
                    "function": "spud_link_tater_llm",
                },
            ),
            mock.patch.object(helpers, "_persist_llm_runtime_counter_delta"),
            mock.patch.object(helpers, "_persist_llm_runtime_history_row"),
            helpers.llm_request_context(
                kind="spudlet",
                source="Game Room",
                source_label="Spudlet - Game Room",
                queue_key="spudlet:game-room",
                priority=0,
            ),
        ):
            call_id = helpers._register_active_llm_call(
                host="llama-cpp://local",
                model="model",
                stream=False,
                message_count=2,
                messages=[{"role": "user", "content": "hello"}],
                initial_state="queued",
            )
            try:
                queued = next(
                    row for row in helpers.get_active_llm_calls_snapshot() if row["id"] == call_id
                )
                self.assertEqual(queued["source_label"], "Spudlet - Game Room")
                self.assertEqual(queued["state"], "queued")
                helpers._set_active_llm_call_state(call_id, "running")
                running = next(
                    row for row in helpers.get_active_llm_calls_snapshot() if row["id"] == call_id
                )
                self.assertEqual(running["state"], "running")
            finally:
                helpers._finish_active_llm_call(call_id)

    def test_direct_spudlet_work_runs_before_background_queue(self):
        scheduler = helpers._LocalLlmRequestScheduler(max_active=1, max_pending=8)
        _first_id, first_future = scheduler.submit(
            call_id="first",
            priority=10,
            queue_key="",
        )
        first_lease = first_future.result(timeout=1)
        _background_id, background_future = scheduler.submit(
            call_id="memory",
            priority=50,
            queue_key="",
        )
        _direct_id, direct_future = scheduler.submit(
            call_id="spudlet",
            priority=0,
            queue_key="spudlet:kitchen",
        )

        first_lease.release()
        direct_lease = direct_future.result(timeout=1)
        self.assertFalse(background_future.done())
        direct_lease.release()
        background_future.result(timeout=1).release()

    def test_same_spudlet_keeps_only_latest_waiting_request(self):
        scheduler = helpers._LocalLlmRequestScheduler(max_active=1, max_pending=8)
        _active_id, active_future = scheduler.submit(
            call_id="active",
            priority=10,
            queue_key="",
        )
        active_lease = active_future.result(timeout=1)
        _stale_id, stale_future = scheduler.submit(
            call_id="stale",
            priority=0,
            queue_key="spudlet:game-room",
        )
        _latest_id, latest_future = scheduler.submit(
            call_id="latest",
            priority=0,
            queue_key="spudlet:game-room",
        )

        with self.assertRaises(helpers.LocalLlmRequestSupersededError):
            stale_future.result(timeout=1)
        active_lease.release()
        latest_future.result(timeout=1).release()

    def test_running_spudlet_reply_is_marked_stale_when_newer_work_arrives(self):
        scheduler = helpers._LocalLlmRequestScheduler(max_active=1, max_pending=8)
        _first_id, first_future = scheduler.submit(
            call_id="first",
            priority=0,
            queue_key="spudlet:office",
        )
        first_lease = first_future.result(timeout=1)
        _latest_id, latest_future = scheduler.submit(
            call_id="latest",
            priority=0,
            queue_key="spudlet:office",
        )

        self.assertTrue(first_lease.is_superseded())
        self.assertFalse(latest_future.done())
        first_lease.release()
        latest_future.result(timeout=1).release()

    def test_interactive_work_cancels_active_background_generation(self):
        scheduler = helpers._LocalLlmRequestScheduler(max_active=1, max_pending=8)
        _background_id, background_future = scheduler.submit(
            call_id="memory",
            priority=50,
            queue_key="spudlet:kitchen",
            request_class="background",
        )
        background_lease = background_future.result(timeout=1)

        _interactive_id, interactive_future = scheduler.submit(
            call_id="voice",
            priority=0,
            queue_key="spudlet:kitchen",
            request_class="interactive",
        )

        self.assertTrue(background_lease.is_superseded())
        self.assertTrue(background_lease.cancel_event.is_set())
        self.assertFalse(interactive_future.done())
        background_lease.release()
        interactive_future.result(timeout=1).release()

    def test_background_work_does_not_supersede_interactive_work(self):
        scheduler = helpers._LocalLlmRequestScheduler(max_active=1, max_pending=8)
        _interactive_id, interactive_future = scheduler.submit(
            call_id="voice",
            priority=0,
            queue_key="spudlet:kitchen",
            request_class="interactive",
        )
        interactive_lease = interactive_future.result(timeout=1)

        _background_id, background_future = scheduler.submit(
            call_id="memory",
            priority=50,
            queue_key="spudlet:kitchen",
            request_class="background",
        )

        self.assertFalse(interactive_lease.is_superseded())
        self.assertFalse(interactive_lease.cancel_event.is_set())
        self.assertFalse(background_future.done())
        interactive_lease.release()
        background_future.result(timeout=1).release()

    def test_background_work_waits_until_scheduler_is_idle(self):
        scheduler = helpers._LocalLlmRequestScheduler(max_active=2, max_pending=8)
        _interactive_id, interactive_future = scheduler.submit(
            call_id="voice",
            priority=0,
            queue_key="spudlet:kitchen",
            request_class="interactive",
        )
        interactive_lease = interactive_future.result(timeout=1)

        _background_id, background_future = scheduler.submit(
            call_id="memory",
            priority=50,
            queue_key="",
            request_class="background",
        )

        self.assertFalse(background_future.done())
        interactive_lease.release()
        background_future.result(timeout=1).release()


class LlamaCppPerformanceTests(unittest.TestCase):
    def setUp(self):
        # These tests construct argv; they must not bind a real host port.
        patcher = mock.patch.object(helpers, "_llama_cpp_native_free_port", return_value=18765)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_default_slot_layout_uses_one_shared_context(self):
        self.assertEqual(helpers.DEFAULT_LLAMA_CPP_SLOT_COUNT, 1)

    def test_slot_count_normalizes_to_supported_modes(self):
        for configured, expected in ((1, 1), (2, 1), (3, 1), (4, 5), (5, 5), (8, 5)):
            with (
                mock.patch.object(helpers, "_safe_redis_text_get", return_value=str(configured)),
                mock.patch.dict(helpers.os.environ, {}, clear=False),
            ):
                self.assertEqual(helpers._llama_cpp_slot_count(), expected)

    def test_five_slot_layout_reserves_slot_four_for_vision(self):
        def setting(key):
            return "5" if key == helpers.HYDRA_LLAMA_CPP_SLOT_COUNT_KEY else ""

        with (
            mock.patch.object(helpers, "_safe_redis_text_get", side_effect=setting),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_SLOT_COUNT": "", "TATER_LLAMA_CPP_VISION_SLOT": ""},
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_slot_id("vision"), 4)

    def test_ram_prompt_cache_defaults_off_and_allows_environment_override(self):
        with mock.patch.dict(
            helpers.os.environ,
            {"TATER_LLAMA_CPP_CACHE_RAM_MIB": "", "LLAMA_ARG_CACHE_RAM": ""},
            clear=False,
        ):
            self.assertEqual(helpers._llama_cpp_cache_ram_mib(), 0)
        with mock.patch.dict(
            helpers.os.environ,
            {"TATER_LLAMA_CPP_CACHE_RAM_MIB": "2048", "LLAMA_ARG_CACHE_RAM": ""},
            clear=False,
        ):
            self.assertEqual(helpers._llama_cpp_cache_ram_mib(), 2048)

    def test_native_backend_is_detected_from_bundled_vulkan_library(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            server_bin = os.path.join(temp_dir, "llama-server")
            with open(server_bin, "w", encoding="utf-8") as handle:
                handle.write("#!/bin/sh\nexit 0\n")
            os.chmod(server_bin, 0o755)
            open(os.path.join(temp_dir, "libggml-vulkan.so.0"), "a", encoding="utf-8").close()
            backend = helpers._llama_cpp_native_binary_backend(server_bin, "")

        self.assertEqual(backend, "vulkan")

    def test_gfx1150_gemma4_vulkan_uses_safe_startup_and_cpu_experts(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with (
                mock.patch.object(helpers, "_llama_cpp_n_ctx", return_value=4096),
                mock.patch.object(helpers, "_llama_cpp_n_batch", return_value=512),
                mock.patch.object(helpers, "_llama_cpp_n_ubatch", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_cache_reuse_tokens", return_value=256),
                mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-1),
                mock.patch.object(helpers, "_llama_cpp_draft_n_gpu_layers", return_value=-1),
                mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=1),
                mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_mtp_enabled", return_value=False),
                mock.patch.object(helpers, "_llama_cpp_mtp_spec_type", return_value="draft-mtp"),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_model", return_value=""),
                mock.patch.object(helpers, "_llama_cpp_flash_attn_enabled", return_value=False),
                mock.patch.object(helpers, "_llama_cpp_offload_kqv_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_chat_template_override_text", return_value=""),
                mock.patch.dict(
                    helpers.os.environ,
                    {
                        "TATER_SETUP_PROFILE": "rocm",
                        "TATER_ROCM_GFX_TARGET": "gfx1150",
                        "TATER_LLAMA_CPP_GPU_BACKEND": "vulkan",
                        "TATER_LLAMA_CPP_GEMMA4_VULKAN_WORKAROUND": "",
                        "TATER_LLAMA_CPP_GEMMA4_NO_WARMUP": "",
                        "TATER_LLAMA_CPP_GEMMA4_CPU_MOE": "",
                        "TATER_LLAMA_CPP_GEMMA4_LOAD_MODE": "",
                        "TATER_LLAMA_CPP_CHAT_FORMAT": "",
                        "TATER_LLAMA_CPP_USE_MLOCK": "0",
                    },
                    clear=False,
                ),
            ):
                command, metadata = helpers._llama_cpp_native_server_command(
                    server_bin="/tmp/llama-server",
                    model_path="/tmp/gemma-4-26B-A4B-it-UD-Q4_K_M.gguf",
                    mmproj_path="",
                    temp_dir=temp_dir,
                )

        self.assertIn("--no-warmup", command)
        self.assertEqual(command[command.index("--parallel") + 1], "1")
        self.assertIn("--kv-unified", command)
        self.assertEqual(command[command.index("--cache-ram") + 1], "0")
        self.assertIn("--no-cache-idle-slots", command)
        self.assertEqual(command[command.index("--load-mode") + 1], "mmap")
        self.assertEqual(command[command.index("--n-cpu-moe") + 1], "99")
        self.assertTrue(metadata["gemma4_vulkan_workaround"])
        self.assertTrue(metadata["warmup_disabled"])
        self.assertEqual(metadata["load_mode"], "mmap")
        self.assertEqual(metadata["cpu_moe_layers"], 99)

    def test_strix_halo_gemma4_keeps_gpu_experts(self):
        with mock.patch.dict(
            helpers.os.environ,
            {
                "TATER_SETUP_PROFILE": "rocm",
                "TATER_ROCM_GFX_TARGET": "gfx1151",
                "TATER_LLAMA_CPP_GPU_BACKEND": "vulkan",
                "TATER_LLAMA_CPP_GEMMA4_CPU_MOE": "",
                "TATER_LLAMA_CPP_GEMMA4_LOAD_MODE": "",
            },
            clear=False,
        ):
            workaround = helpers._llama_cpp_gemma4_vulkan_workarounds(
                "/tmp/gemma-4-26B-A4B-it-UD-Q4_K_M.gguf",
                "/tmp/llama-server",
            )

        self.assertTrue(workaround["no_warmup"])
        self.assertEqual(workaround["load_mode"], "")
        self.assertEqual(workaround["cpu_moe_layers"], 0)

    def test_gpu_layer_modes_keep_auto_and_all_distinct(self):
        for configured, expected, argument in (
            ("auto", -1, "auto"),
            ("all", -2, "all"),
            ("gpu", -2, "all"),
            ("cpu", 0, "0"),
            ("42", 42, "42"),
        ):
            with self.subTest(configured=configured):
                with mock.patch.dict(
                    helpers.os.environ,
                    {"TATER_LLAMA_CPP_N_GPU_LAYERS": configured},
                    clear=False,
                ):
                    value = helpers._llama_cpp_n_gpu_layers()
                self.assertEqual(value, expected)
                self.assertEqual(helpers._llama_cpp_gpu_layers_argument(value), argument)

    def test_strix_halo_defaults_to_all_but_explicit_auto_wins(self):
        with (
            mock.patch.object(helpers, "_llama_cpp_strix_halo_full_offload_default", return_value=True),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_N_GPU_LAYERS": ""},
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_n_gpu_layers(), -2)

        with (
            mock.patch.object(helpers, "_llama_cpp_strix_halo_full_offload_default", return_value=True),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_N_GPU_LAYERS": "auto"},
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_n_gpu_layers(), -1)

    def test_draft_gpu_layers_inherit_target_or_accept_override(self):
        with (
            mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-2),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_DRAFT_N_GPU_LAYERS": ""},
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_draft_n_gpu_layers(), -2)

        with (
            mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-2),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_DRAFT_N_GPU_LAYERS": "auto"},
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_draft_n_gpu_layers(), -1)

    def test_explicit_none_runs_to_eos_or_context_boundary(self):
        client = helpers.LlamaCppLLMClientWrapper(model="test-model")
        chat_kwargs = client._build_chat_kwargs(
            None,
            {"max_tokens": None, "temperature": 0.0},
        )
        payload = helpers._llama_cpp_native_completion_payload("prompt", chat_kwargs)

        self.assertEqual(chat_kwargs["max_tokens"], -1)
        self.assertEqual(payload["n_predict"], -1)

    def test_omitted_llama_limit_runs_to_eos_or_context_boundary(self):
        payload = helpers._llama_cpp_native_completion_payload(
            "prompt",
            {"temperature": 0.0},
        )

        self.assertEqual(payload["n_predict"], -1)

    def test_explicit_llama_limit_is_preserved(self):
        client = helpers.LlamaCppLLMClientWrapper(model="test-model")
        chat_kwargs = client._build_chat_kwargs(
            None,
            {"max_tokens": 4096, "temperature": 0.0},
        )
        payload = helpers._llama_cpp_native_completion_payload("prompt", chat_kwargs)

        self.assertEqual(chat_kwargs["max_tokens"], 4096)
        self.assertEqual(payload["n_predict"], 4096)

    def test_llama_context_exhaustion_is_reported(self):
        result = helpers._llama_cpp_native_completion_result(
            model_token="test-model",
            response={
                "content": '{"partial":"value',
                "tokens_evaluated": 100,
                "stop_type": "limit",
                "generation_settings": {"n_predict": -1},
                "timings": {"predicted_n": 3996},
            },
            generation_elapsed=1.0,
        )

        self.assertEqual(result["_finish_reason"], "length")
        self.assertEqual(result["_limit_reason"], "context")

    def test_mtp_keeps_speculation_and_disables_context_checkpoints(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with (
                mock.patch.object(helpers, "_llama_cpp_n_ctx", return_value=4096),
                mock.patch.object(helpers, "_llama_cpp_n_batch", return_value=512),
                mock.patch.object(helpers, "_llama_cpp_n_ubatch", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_cache_reuse_tokens", return_value=256),
                mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-2),
                mock.patch.object(helpers, "_llama_cpp_draft_n_gpu_layers", return_value=-2),
                mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
                mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_mtp_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_mtp_spec_type", return_value="draft-mtp"),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_tokens", return_value=2),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_model", return_value=""),
                mock.patch.object(helpers, "_llama_cpp_flash_attn_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_offload_kqv_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_chat_template_override_text", return_value=""),
                mock.patch.dict(
                    helpers.os.environ,
                    {
                        "TATER_LLAMA_CPP_CTX_CHECKPOINTS": "",
                        "LLAMA_ARG_CTX_CHECKPOINTS": "",
                        "TATER_LLAMA_CPP_CHAT_FORMAT": "",
                        "TATER_LLAMA_CPP_USE_MLOCK": "0",
                    },
                    clear=False,
                ),
            ):
                command, metadata = helpers._llama_cpp_native_server_command(
                    server_bin="/tmp/llama-server",
                    model_path="/tmp/model.gguf",
                    mmproj_path="",
                    temp_dir=temp_dir,
                )

        self.assertEqual(command[command.index("--ctx-checkpoints") + 1], "0")
        self.assertEqual(command[command.index("--n-gpu-layers") + 1], "all")
        self.assertEqual(command[command.index("--spec-type") + 1], "draft-mtp")
        self.assertEqual(command[command.index("--spec-draft-n-max") + 1], "2")
        self.assertEqual(command[command.index("--spec-draft-ngl") + 1], "all")
        self.assertEqual(command[command.index("--parallel") + 1], "2")
        self.assertEqual(command[command.index("--ctx-size") + 1], "4096")
        self.assertIn("--kv-unified", command)
        self.assertEqual(command[command.index("--cache-ram") + 1], "0")
        self.assertIn("--no-cache-idle-slots", command)
        self.assertIn("--no-context-shift", command)
        self.assertEqual(metadata["n_ctx"], 4096)
        self.assertEqual(metadata["n_ctx_total"], 4096)
        self.assertEqual(metadata["n_ctx_estimated_per_slot"], 2048)
        self.assertTrue(metadata["kv_unified"])
        self.assertEqual(metadata["cache_ram_mib"], 0)
        self.assertEqual(metadata["ctx_checkpoints"], 0)
        self.assertEqual(metadata["configured_slot_count"], 2)
        self.assertEqual(metadata["slot_count"], 2)
        self.assertFalse(metadata["mtp_single_slot_workaround"])
        self.assertTrue(metadata["mtp_enabled"])
        self.assertEqual(metadata["n_gpu_layers"], -2)
        self.assertEqual(metadata["draft_n_gpu_layers"], -2)
        self.assertEqual(metadata["speculative_method"], "draft-mtp")

    def test_speculative_method_aliases_are_normalized(self):
        for configured, expected in (
            ("mtp", "draft-mtp"),
            ("dflash", "draft-dflash"),
            ("dspark", "draft-dspark"),
            ("unsupported", "draft-mtp"),
        ):
            with self.subTest(configured=configured):
                with mock.patch.object(helpers, "_safe_redis_text_get", return_value=configured):
                    self.assertEqual(helpers._llama_cpp_mtp_spec_type(), expected)

    def test_speculative_method_uses_environment_when_setting_is_unset(self):
        with (
            mock.patch.object(helpers, "_safe_redis_text_get", return_value=""),
            mock.patch.dict(
                helpers.os.environ,
                {
                    "TATER_LLAMA_CPP_SPECULATIVE_METHOD": "dspark",
                    "TATER_LLAMA_CPP_MTP_SPEC_TYPE": "",
                },
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_mtp_spec_type(), "draft-dspark")

    def test_speculative_draft_model_uses_environment_when_setting_is_unset(self):
        with (
            mock.patch.object(helpers, "_safe_redis_text_get", return_value=""),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_MTP_DRAFT_MODEL": "org/draft:model.gguf"},
                clear=False,
            ),
        ):
            self.assertEqual(helpers._llama_cpp_mtp_draft_model(), "org/draft:model.gguf")

    def test_dflash_uses_selected_method_and_matching_draft_model(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with (
                mock.patch.object(helpers, "_llama_cpp_n_ctx", return_value=4096),
                mock.patch.object(helpers, "_llama_cpp_n_batch", return_value=512),
                mock.patch.object(helpers, "_llama_cpp_n_ubatch", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_cache_reuse_tokens", return_value=256),
                mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-1),
                mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
                mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_mtp_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_mtp_spec_type", return_value="draft-dflash"),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_tokens", return_value=15),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_model", return_value="org/model::Qwen3.6-35B-A3B-DFlash-Q8_0.gguf"),
                mock.patch.object(helpers, "_download_llama_cpp_model", return_value="/tmp/dflash.gguf"),
                mock.patch.object(helpers, "_llama_cpp_flash_attn_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_offload_kqv_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_chat_template_override_text", return_value=""),
                mock.patch.dict(
                    helpers.os.environ,
                    {
                        "TATER_LLAMA_CPP_CHAT_FORMAT": "",
                        "TATER_LLAMA_CPP_USE_MLOCK": "0",
                    },
                    clear=False,
                ),
            ):
                command, metadata = helpers._llama_cpp_native_server_command(
                    server_bin="/tmp/llama-server",
                    model_path="/tmp/Qwen3.6-35B-A3B-MTP-Q4_K_M.gguf",
                    mmproj_path="",
                    temp_dir=temp_dir,
                )
                other, other_metadata = helpers._llama_cpp_native_server_command(
                    server_bin="/tmp/llama-server",
                    model_path="/tmp/Qwen3.6-27B-Q4_K_M.gguf",
                    mmproj_path="",
                    temp_dir=temp_dir,
                )

        self.assertEqual(command[command.index("--spec-type") + 1], "draft-dflash")
        self.assertEqual(command[command.index("--spec-draft-n-max") + 1], "15")
        self.assertEqual(command[command.index("--model-draft") + 1], "/tmp/dflash.gguf")
        self.assertEqual(command[command.index("--parallel") + 1], "2")
        self.assertEqual(metadata["speculative_method"], "draft-dflash")
        self.assertEqual(metadata["speculative_draft_model_path"], "/tmp/dflash.gguf")
        self.assertFalse(metadata["mtp_single_slot_workaround"])
        self.assertNotIn("--spec-type", other)
        self.assertNotIn("--model-draft", other)
        self.assertFalse(other_metadata["speculative_enabled"])

    def test_selected_cached_draft_can_load_from_an_older_revision_without_a_download(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            cached = root / "models--org--gemma" / "snapshots" / "earlier" / "gemma-4-26b-MTP-Q8_0.gguf"
            cached.parent.mkdir(parents=True)
            cached.touch()
            with (
                mock.patch.object(helpers, "_llama_cpp_model_root", return_value=str(root)),
                mock.patch.object(helpers, "_hf_hub_download_with_progress_worker") as download,
            ):
                path = helpers._download_llama_cpp_model(f"org/gemma::{cached.name}", prefer_cached=True)
            self.assertEqual(path, str(cached))
            download.assert_not_called()

    def test_qwen_hybrid_mtp_uses_single_slot_on_apple_silicon(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with (
                mock.patch.object(helpers.platform, "system", return_value="Darwin"),
                mock.patch.object(helpers.platform, "machine", return_value="arm64"),
                mock.patch.object(helpers, "_llama_cpp_n_ctx", return_value=70000),
                mock.patch.object(helpers, "_llama_cpp_n_batch", return_value=512),
                mock.patch.object(helpers, "_llama_cpp_n_ubatch", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_cache_reuse_tokens", return_value=256),
                mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-1),
                mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
                mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_mtp_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_mtp_spec_type", return_value="draft-mtp"),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_tokens", return_value=2),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_model", return_value=""),
                mock.patch.object(helpers, "_llama_cpp_flash_attn_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_offload_kqv_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_chat_template_override_text", return_value=""),
                mock.patch.dict(
                    helpers.os.environ,
                    {
                        "TATER_LLAMA_CPP_MTP_SINGLE_SLOT": "",
                        "TATER_LLAMA_CPP_MTP_STALL_TIMEOUT_SECONDS": "",
                        "TATER_LLAMA_CPP_CHAT_FORMAT": "",
                        "TATER_LLAMA_CPP_USE_MLOCK": "0",
                    },
                    clear=False,
                ),
            ):
                command, metadata = helpers._llama_cpp_native_server_command(
                    server_bin="/tmp/llama-server",
                    model_path="/tmp/Qwen3.6-35B-A3B-MTP-Q4_K_M.gguf",
                    mmproj_path="",
                    temp_dir=temp_dir,
                )

        self.assertEqual(command[command.index("--parallel") + 1], "1")
        self.assertIn("--kv-unified", command)
        self.assertEqual(command[command.index("--cache-ram") + 1], "0")
        self.assertEqual(command[command.index("--ctx-size") + 1], "70000")
        self.assertIn("--spec-type", command)
        self.assertEqual(metadata["configured_slot_count"], 2)
        self.assertEqual(metadata["slot_count"], 1)
        self.assertTrue(metadata["mtp_single_slot_workaround"])
        self.assertEqual(metadata["mtp_stall_timeout_seconds"], 120.0)

    def test_gemma4_hybrid_mtp_uses_single_slot_on_apple_silicon(self):
        with (
            mock.patch.object(helpers.platform, "system", return_value="Darwin"),
            mock.patch.object(helpers.platform, "machine", return_value="arm64"),
            mock.patch.dict(
                helpers.os.environ,
                {"TATER_LLAMA_CPP_MTP_SINGLE_SLOT": ""},
                clear=False,
            ),
        ):
            enabled = helpers._llama_cpp_mtp_single_slot_workaround(
                "TaterTotterson/gemma-4-26B-A4B-it-GGUF-Tater-NoThink::gemma-4-26B-A4B-it-UD-Q4_K_M.gguf",
                mtp_enabled=True,
                spec_type="draft-mtp",
            )

        self.assertTrue(enabled)

    def test_qwen_hybrid_mtp_watchdog_streams_progress_and_uses_auto_slot(self):
        state = {"base_url": "http://127.0.0.1:1234"}
        metadata = {
            "slot_count": 1,
            "supports_vision": False,
            "mtp_stall_timeout_seconds": 120.0,
        }
        completion = {
            "content": "ok",
            "timings": {"prompt_n": 2, "predicted_n": 1},
        }
        with (
            mock.patch.object(
                helpers,
                "_llama_cpp_native_worker_load",
                return_value=metadata,
            ),
            mock.patch.object(
                helpers,
                "_llama_cpp_native_json_post",
                return_value={"prompt": "user: hello\nassistant:"},
            ),
            mock.patch.object(
                helpers,
                "_llama_cpp_native_stream_post",
                return_value=completion,
            ) as stream_post,
        ):
            result = helpers._llama_cpp_native_worker_chat(
                state,
                "model",
                [{"role": "user", "content": "hello"}],
                {"max_tokens": 20},
                vision=False,
                slot_id=1,
                timeout=0.0,
            )

        payload = stream_post.call_args.args[2]
        self.assertTrue(payload["stream"])
        self.assertTrue(payload["return_progress"])
        self.assertNotIn("id_slot", payload)
        self.assertEqual(stream_post.call_args.kwargs["timeout"], 120.0)
        self.assertEqual(result["message"]["content"], "ok")

    def test_unified_vision_server_keeps_text_batch_settings(self):
        def n_ctx(*, vision=False):
            return 4096 if vision else 70000

        def n_batch(*, vision=False):
            return 128 if vision else 512

        def n_ubatch(*, vision=False):
            return 128 if vision else 0

        with tempfile.TemporaryDirectory() as temp_dir:
            with (
                mock.patch.object(helpers, "_llama_cpp_n_ctx", side_effect=n_ctx),
                mock.patch.object(helpers, "_llama_cpp_n_batch", side_effect=n_batch),
                mock.patch.object(helpers, "_llama_cpp_n_ubatch", side_effect=n_ubatch),
                mock.patch.object(helpers, "_llama_cpp_cache_reuse_tokens", return_value=256),
                mock.patch.object(helpers, "_llama_cpp_n_gpu_layers", return_value=-1),
                mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
                mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
                mock.patch.object(helpers, "_llama_cpp_mtp_enabled", return_value=False),
                mock.patch.object(helpers, "_llama_cpp_mtp_spec_type", return_value="draft-mtp"),
                mock.patch.object(helpers, "_llama_cpp_mtp_draft_model", return_value=""),
                mock.patch.object(helpers, "_llama_cpp_flash_attn_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_offload_kqv_enabled", return_value=True),
                mock.patch.object(helpers, "_llama_cpp_chat_template_override_text", return_value=""),
                mock.patch.dict(
                    helpers.os.environ,
                    {
                        "TATER_LLAMA_CPP_CHAT_FORMAT": "",
                        "TATER_LLAMA_CPP_USE_MLOCK": "0",
                    },
                    clear=False,
                ),
            ):
                command, metadata = helpers._llama_cpp_native_server_command(
                    server_bin="/tmp/llama-server",
                    model_path="/tmp/model.gguf",
                    mmproj_path="/tmp/mmproj.gguf",
                    temp_dir=temp_dir,
                )

        self.assertEqual(command[command.index("--batch-size") + 1], "512")
        self.assertNotIn("--ubatch-size", command)
        self.assertEqual(command[command.index("--cache-reuse") + 1], "256")
        self.assertEqual(metadata["n_batch"], 512)
        self.assertEqual(metadata["cache_reuse_tokens"], 256)

    def test_cache_namespaces_reserve_base_and_assign_each_hydra_head(self):
        def slot_id(scope="base", value=None):
            if value is not None:
                try:
                    return int(value)
                except Exception:
                    return -1
            return 4 if scope == "vision" else 0

        with (
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=5),
            mock.patch.object(helpers, "_llama_cpp_slot_id", side_effect=slot_id),
            mock.patch.object(helpers, "_safe_redis_text_get", return_value=""),
        ):
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:astraeus", configured_slot=-1
                ),
                1,
            )
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:hermes:final", configured_slot=-1
                ),
                2,
            )
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:thanatos:state", configured_slot=-1
                ),
                3,
            )
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:hermes:final", configured_slot=1
                ),
                2,
            )
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:thanatos:state", configured_slot=2
                ),
                3,
            )
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "", configured_slot=0
                ),
                0,
            )
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:hermes:final", vision=True
                ),
                4,
            )

        with (
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=5),
            mock.patch.object(helpers, "_llama_cpp_slot_id", side_effect=slot_id),
            mock.patch.object(helpers, "_safe_redis_text_get", return_value="1"),
        ):
            self.assertEqual(
                helpers._llama_cpp_cache_namespace_slot(
                    "hydra:hermes:final", configured_slot=-1
                ),
                1,
            )

    def test_parent_engine_does_not_serialize_parallel_slots(self):
        class Engine:
            def __init__(self):
                self.active = 0
                self.max_active = 0
                self.lock = threading.Lock()

            def request(self, *_args, **_kwargs):
                with self.lock:
                    self.active += 1
                    self.max_active = max(self.max_active, self.active)
                time.sleep(0.08)
                with self.lock:
                    self.active -= 1
                return {"message": {"role": "assistant", "content": "ok"}}

        engine = Engine()
        bundle = {"engine": engine, "lock": threading.RLock()}
        with (
            mock.patch.object(
                helpers, "_load_llama_cpp_engine_bundle", return_value=bundle
            ),
            mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
        ):
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [
                    executor.submit(
                        helpers._llama_cpp_engine_chat_completion,
                        "model",
                        [{"role": "user", "content": "hello"}],
                        {},
                        slot_id=index,
                    )
                    for index in range(2)
                ]
                [future.result(timeout=2) for future in futures]

        self.assertEqual(engine.max_active, 2)

    def test_parent_engine_recycles_after_chat_timeout(self):
        class Engine:
            def __init__(self):
                self.cache_key = ("timeout-test",)
                self.shutdown_calls = 0

            def request(self, *_args, **_kwargs):
                raise TimeoutError("Tater llama.cpp engine timed out during chat.")

            def shutdown(self):
                self.shutdown_calls += 1

        engine = Engine()
        bundle = {"engine": engine}
        helpers._LLAMA_CPP_ENGINE_CACHE[engine.cache_key] = bundle
        try:
            with (
                mock.patch.object(
                    helpers, "_load_llama_cpp_engine_bundle", return_value=bundle
                ),
                mock.patch.object(helpers, "_llama_cpp_slot_id", return_value=0),
            ):
                with self.assertRaises(TimeoutError):
                    helpers._llama_cpp_engine_chat_completion(
                        "model",
                        [{"role": "user", "content": "hello"}],
                        {},
                        timeout=1,
                    )
        finally:
            helpers._LLAMA_CPP_ENGINE_CACHE.pop(engine.cache_key, None)

        self.assertEqual(engine.shutdown_calls, 1)

    def test_native_shutdown_verifies_a_server_that_does_not_exit(self):
        class Process:
            pid = 43210

            def __init__(self):
                self.kill_calls = 0

            def poll(self):
                return None

            def kill(self):
                self.kill_calls += 1

            def wait(self, timeout=None):
                raise TimeoutError(f"still running after {timeout}")

        process = Process()
        state = {
            "process": process,
            "metadata": {"server_bin": "/tmp/llama-server"},
        }
        with (
            mock.patch.object(helpers.sys, "platform", "darwin"),
            mock.patch.object(
                helpers,
                "_terminate_managed_llama_cpp_server_pids",
                return_value={"requested": [43210], "terminated": [43210], "remaining": []},
            ) as terminate,
        ):
            helpers._llama_cpp_native_shutdown_state(state)

        self.assertGreaterEqual(process.kill_calls, 1)
        terminate.assert_called_once()
        self.assertEqual(state, {})

    def test_engine_worker_uses_posix_spawn_compatible_options_on_macos(self):
        process = SimpleNamespace(
            poll=lambda: None,
            stdout=[],
            stderr=[],
        )
        engine = helpers._TaterLlamaCppEngineProcess(
            cache_key=("process-group-test",),
            model_token="model",
        )

        with (
            mock.patch.object(helpers.sys, "platform", "darwin"),
            mock.patch.object(helpers.subprocess, "Popen", return_value=process) as popen,
            mock.patch.object(helpers.threading, "Thread") as thread,
        ):
            engine.start()

        self.assertFalse(popen.call_args.kwargs["close_fds"])
        self.assertNotIn("start_new_session", popen.call_args.kwargs)
        self.assertEqual(thread.call_count, 2)

    def test_engine_worker_starts_in_dedicated_process_group_on_linux(self):
        process = SimpleNamespace(
            poll=lambda: None,
            stdout=[],
            stderr=[],
        )
        engine = helpers._TaterLlamaCppEngineProcess(
            cache_key=("process-group-linux-test",),
            model_token="model",
        )

        with (
            mock.patch.object(helpers.sys, "platform", "linux"),
            mock.patch.object(helpers.subprocess, "Popen", return_value=process) as popen,
            mock.patch.object(helpers.threading, "Thread"),
        ):
            engine.start()

        if helpers.os.name != "nt":
            self.assertTrue(popen.call_args.kwargs["start_new_session"])

    def test_engine_shutdown_terminates_worker_process_group(self):
        process = SimpleNamespace(
            poll=lambda: None,
            stdin=mock.Mock(),
        )
        engine = helpers._TaterLlamaCppEngineProcess(
            cache_key=("process-group-shutdown-test",),
            model_token="model",
        )
        engine.process = process

        with (
            mock.patch.object(engine, "request", return_value={"shutdown": True}),
            mock.patch.object(helpers, "_terminate_process") as terminate,
        ):
            engine.shutdown()

        terminate.assert_called_once_with(
            process,
            timeout=5.0,
            process_group=helpers._llama_cpp_engine_uses_process_group(),
        )

    def test_native_stream_parser_emits_chunks_and_keeps_timings(self):
        class Response:
            status_code = 200
            text = ""

            def __init__(self):
                self.closed = False

            def raise_for_status(self):
                return None

            def iter_lines(self, decode_unicode=False):
                self.decode_unicode = decode_unicode
                return iter(
                    [
                        (
                            'data: {"content":"","prompt_progress":'
                            '{"total":2,"cache":0,"processed":1,"time_ms":5}}'
                        ).encode("utf-8"),
                        'data: {"content":"Spud Lord! 👋"}'.encode("utf-8"),
                        'data: {"content":" What’s good? 🐶🎮"}'.encode("utf-8"),
                        (
                            'data: {"content":"","timings":'
                            '{"prompt_n":2,"predicted_n":2}}'
                        ).encode("utf-8"),
                        b"data: [DONE]",
                    ]
                )

            def close(self):
                self.closed = True

        response = Response()
        session = SimpleNamespace(post=lambda *_args, **_kwargs: response)
        chunks = []
        with mock.patch.object(
            helpers, "_llama_cpp_native_http_session", return_value=session
        ):
            payload = helpers._llama_cpp_native_stream_post(
                "http://127.0.0.1:1234",
                "/completion",
                {"prompt": "x"},
                stream_callback=chunks.append,
            )

        self.assertFalse(response.decode_unicode)
        self.assertEqual(chunks, ["Spud Lord! 👋", " What’s good? 🐶🎮"])
        self.assertEqual(payload["content"], "Spud Lord! 👋 What’s good? 🐶🎮")
        self.assertEqual(payload["timings"]["prompt_n"], 2)
        self.assertTrue(response.closed)

    def test_native_stream_cancellation_closes_the_active_response(self):
        class Response:
            status_code = 200
            text = ""

            def __init__(self):
                self.started = threading.Event()
                self.closed = threading.Event()

            def raise_for_status(self):
                return None

            def iter_lines(self, decode_unicode=False):
                del decode_unicode
                self.started.set()
                self.closed.wait(timeout=2)
                raise RuntimeError("response closed")
                yield b""

            def close(self):
                self.closed.set()

        response = Response()
        session = SimpleNamespace(post=lambda *_args, **_kwargs: response)
        cancel_event = threading.Event()

        with (
            mock.patch.object(
                helpers,
                "_llama_cpp_native_http_session",
                return_value=session,
            ),
            ThreadPoolExecutor(max_workers=1) as executor,
        ):
            future = executor.submit(
                helpers._llama_cpp_native_stream_post,
                "http://127.0.0.1:1234",
                "/completion",
                {"prompt": "x"},
                stream_callback=lambda _chunk: None,
                cancel_event=cancel_event,
            )
            self.assertTrue(response.started.wait(timeout=1))
            cancel_event.set()
            with self.assertRaises(helpers.LocalLlmRequestSupersededError):
                future.result(timeout=1)

        self.assertTrue(response.closed.is_set())


class ProviderCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    def test_model_thinking_is_opt_in_by_default(self):
        self.assertFalse(helpers.DEFAULT_HYDRA_LLM_THINKING_ENABLED)
        with mock.patch.object(helpers, "_safe_redis_text_get", return_value=""), mock.patch.dict(
            os.environ,
            {
                "TATER_HYDRA_LLM_THINKING_ENABLED": "",
                "TATER_LLM_THINKING_ENABLED": "",
            },
        ):
            self.assertFalse(helpers.hydra_llm_thinking_enabled())

    def test_hydra_reasoning_debug_builds_a_compact_preview(self):
        debug = {}
        hydra_runtime._populate_llm_reasoning_debug(
            debug,
            response={"message": {"content": "Visible", "reasoning_content": "  compare   the options carefully  "}},
        )

        self.assertEqual(debug["reasoning_content"], "compare   the options carefully")
        self.assertEqual(debug["reasoning_summary"], "compare the options carefully")
        self.assertEqual(debug["reasoning_chars"], 31)

    def test_thinking_setting_controls_local_templates_and_inline_reasoning(self):
        with mock.patch.object(helpers, "hydra_llm_thinking_enabled", return_value=True):
            self.assertEqual(
                helpers._local_no_thinking_template_variants(False)[0],
                {"enable_thinking": True},
            )
            message = helpers._normalized_assistant_message(
                content="<think>check the facts</think>Visible answer",
            )

        self.assertEqual(message["content"], "Visible answer")
        self.assertEqual(message["reasoning_content"], "check the facts")

        with mock.patch.object(helpers, "hydra_llm_thinking_enabled", return_value=False):
            disabled_message = helpers._normalized_assistant_message(
                content="<think>private work</think>Visible answer",
            )

        self.assertEqual(disabled_message, {"role": "assistant", "content": "Visible answer"})

    def test_sanitized_tool_history_preserves_separate_reasoning(self):
        messages = helpers._sanitize_chat_messages(
            [
                {
                    "role": "assistant",
                    "content": "",
                    "reasoning_content": "choose the lookup tool",
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": "{}"},
                        }
                    ],
                }
            ]
        )

        self.assertEqual(messages[0]["reasoning_content"], "choose the lookup tool")
        self.assertEqual(messages[0]["tool_calls"][0]["function"]["name"], "lookup")

    async def test_openai_compatible_enables_and_preserves_structured_reasoning(self):
        class Completions:
            async def create(self, **kwargs):
                self.kwargs = dict(kwargs)
                return SimpleNamespace(
                    model="test-model",
                    choices=[
                        SimpleNamespace(
                            finish_reason="stop",
                            message=SimpleNamespace(
                                role="assistant",
                                content="Visible answer",
                                reasoning_content="private work",
                            ),
                        )
                    ],
                    usage=SimpleNamespace(prompt_tokens=2, completion_tokens=3, total_tokens=5),
                )

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(host="http://127.0.0.1:1234", model="test-model")
        wrapper.client = SimpleNamespace(chat=SimpleNamespace(completions=completions))

        with mock.patch.object(helpers, "hydra_llm_thinking_enabled", return_value=True):
            result = await wrapper.chat([{"role": "user", "content": "hello"}])

        self.assertEqual(completions.kwargs["reasoning_effort"], "medium")
        self.assertEqual(result["message"]["content"], "Visible answer")
        self.assertEqual(result["message"]["reasoning_content"], "private work")

    async def test_openai_stream_keeps_reasoning_out_of_visible_callback(self):
        class Stream:
            def __aiter__(self):
                async def events():
                    yield SimpleNamespace(
                        model="test-model",
                        choices=[
                            SimpleNamespace(
                                finish_reason=None,
                                delta=SimpleNamespace(content=None, reasoning_content="private work"),
                            )
                        ],
                        usage=None,
                    )
                    yield SimpleNamespace(
                        model="test-model",
                        choices=[
                            SimpleNamespace(
                                finish_reason="stop",
                                delta=SimpleNamespace(content="Visible answer", reasoning_content=None),
                            )
                        ],
                        usage=None,
                    )

                return events()

        class Completions:
            async def create(self, **kwargs):
                self.kwargs = dict(kwargs)
                return Stream()

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(host="http://127.0.0.1:1234", model="test-model")
        wrapper.client = SimpleNamespace(chat=SimpleNamespace(completions=completions))
        visible_chunks = []

        with mock.patch.object(helpers, "hydra_llm_thinking_enabled", return_value=True):
            result = await wrapper.chat(
                [{"role": "user", "content": "hello"}],
                stream_callback=visible_chunks.append,
            )

        self.assertEqual(visible_chunks, ["Visible answer"])
        self.assertEqual(result["message"]["reasoning_content"], "private work")

    def test_remote_llama_chat_payload_uses_supported_reasoning_controls(self):
        with mock.patch.object(helpers, "hydra_llm_thinking_enabled", return_value=True):
            payload = helpers._llama_cpp_oai_chat_payload(
                model_token="test-model",
                messages=[{"role": "user", "content": "hello"}],
                chat_kwargs={"tools": []},
            )

        self.assertEqual(payload["reasoning_effort"], "medium")
        self.assertEqual(payload["reasoning_format"], "deepseek")
        self.assertTrue(payload["chat_template_kwargs"]["enable_thinking"])

        with mock.patch.object(helpers, "hydra_llm_thinking_enabled", return_value=False):
            disabled_payload = helpers._llama_cpp_oai_chat_payload(
                model_token="test-model",
                messages=[{"role": "user", "content": "hello"}],
                chat_kwargs={"tools": []},
            )

        self.assertEqual(disabled_payload["reasoning_effort"], "none")
        self.assertEqual(disabled_payload["reasoning_format"], "none")
        self.assertFalse(disabled_payload["chat_template_kwargs"]["enable_thinking"])

    async def test_openai_compatible_accumulates_streamed_native_tool_call(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class Stream:
            def __aiter__(self):
                async def events():
                    yield SimpleNamespace(
                        model="test-model",
                        choices=[
                            SimpleNamespace(
                                finish_reason=None,
                                delta=SimpleNamespace(
                                    content=None,
                                    tool_calls=[
                                        SimpleNamespace(
                                            index=0,
                                            id="call_read",
                                            function=SimpleNamespace(
                                                name="read_file",
                                                arguments='{"path":"/tmp/',
                                            ),
                                        )
                                    ],
                                ),
                            )
                        ],
                        usage=None,
                    )
                    yield SimpleNamespace(
                        model="test-model",
                        choices=[
                            SimpleNamespace(
                                finish_reason="tool_calls",
                                delta=SimpleNamespace(
                                    content=None,
                                    tool_calls=[
                                        SimpleNamespace(
                                            index=0,
                                            id=None,
                                            function=SimpleNamespace(
                                                name=None,
                                                arguments='a.txt"}',
                                            ),
                                        )
                                    ],
                                ),
                            )
                        ],
                        usage=None,
                    )

                return events()

        class Completions:
            async def create(self, **kwargs):
                self.kwargs = dict(kwargs)
                return Stream()

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        wrapper.client = SimpleNamespace(
            chat=SimpleNamespace(completions=completions)
        )

        result = await wrapper.chat(
            [{"role": "user", "content": "read the file"}],
            tools=[tool],
            stream_callback=lambda _chunk: None,
        )

        self.assertTrue(completions.kwargs["stream"])
        self.assertEqual(result["finish_reason"], "tool_calls")
        self.assertEqual(
            result["message"]["tool_calls"][0]["function"]["arguments"],
            {"path": "/tmp/a.txt"},
        )

    async def test_openai_compatible_forwards_and_preserves_native_tool_calls(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class Completions:
            async def create(self, **kwargs):
                self.kwargs = dict(kwargs)
                return SimpleNamespace(
                    model="test-model",
                    choices=[
                        SimpleNamespace(
                            finish_reason="tool_calls",
                            message=SimpleNamespace(
                                role="assistant",
                                content=None,
                                tool_calls=[
                                    SimpleNamespace(
                                        id="call_read",
                                        type="function",
                                        function=SimpleNamespace(
                                            name="read_file",
                                            arguments='{"path":"/tmp/a.txt"}',
                                        ),
                                    )
                                ],
                            ),
                        )
                    ],
                    usage=SimpleNamespace(
                        prompt_tokens=3,
                        completion_tokens=2,
                        total_tokens=5,
                    ),
                )

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        wrapper.client = SimpleNamespace(
            chat=SimpleNamespace(completions=completions)
        )

        result = await wrapper.chat(
            [{"role": "user", "content": "read the file"}],
            tools=[tool],
        )

        self.assertEqual(completions.kwargs["tools"], [tool])
        self.assertEqual(result["finish_reason"], "tool_calls")
        self.assertEqual(
            result["message"]["tool_calls"][0]["function"],
            {"name": "read_file", "arguments": {"path": "/tmp/a.txt"}},
        )

    def test_remote_llama_uses_chat_completions_for_native_tools(self):
        client = helpers.LlamaCppRemoteLLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )
        captured = {}

        def fake_post(_host, path, payload, **_kwargs):
            captured["path"] = path
            captured["payload"] = dict(payload)
            return {
                "model": "test-model",
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call_read",
                                    "type": "function",
                                    "function": {
                                        "name": "read_file",
                                        "arguments": '{"path":"/tmp/a.txt"}',
                                    },
                                }
                            ],
                        },
                    }
                ],
                "usage": {
                    "prompt_tokens": 3,
                    "completion_tokens": 2,
                    "total_tokens": 5,
                },
            }

        with (
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=4),
            mock.patch.object(
                helpers, "_llama_cpp_native_json_post", side_effect=fake_post
            ),
        ):
            result = client._chat_sync(
                [{"role": "user", "content": "read the file"}],
                _cache_namespace="hydra:hermes:final",
                tools=[tool],
            )

        self.assertEqual(captured["path"], "/v1/chat/completions")
        self.assertEqual(captured["payload"]["tools"], [tool])
        self.assertTrue(captured["payload"]["cache_prompt"])
        self.assertEqual(captured["payload"]["id_slot"], 2)
        self.assertEqual(result["finish_reason"], "tool_calls")
        self.assertEqual(
            result["message"]["tool_calls"][0]["function"]["arguments"],
            {"path": "/tmp/a.txt"},
        )

    def test_internal_llama_worker_uses_chat_completions_for_native_tools(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )
        captured = {}

        def fake_post(_host, path, payload, **_kwargs):
            captured["path"] = path
            captured["payload"] = dict(payload)
            return {
                "model": "test-model",
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call_read",
                                    "type": "function",
                                    "function": {
                                        "name": "read_file",
                                        "arguments": '{"path":"/tmp/a.txt"}',
                                    },
                                }
                            ],
                        },
                    }
                ],
                "usage": {},
            }

        with (
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=4),
            mock.patch.object(
                helpers,
                "_llama_cpp_native_worker_load",
                return_value={"slot_count": 4},
            ),
            mock.patch.object(
                helpers,
                "_llama_cpp_native_json_post",
                side_effect=fake_post,
            ),
        ):
            result = helpers._llama_cpp_native_worker_chat(
                {"base_url": "http://127.0.0.1:1234"},
                "test-model",
                [{"role": "user", "content": "read the file"}],
                {"tools": [tool]},
                vision=False,
                slot_id=3,
                timeout=30.0,
            )

        self.assertEqual(captured["path"], "/v1/chat/completions")
        self.assertEqual(captured["payload"]["tools"], [tool])
        self.assertTrue(captured["payload"]["cache_prompt"])
        self.assertEqual(captured["payload"]["id_slot"], 3)
        self.assertEqual(result["finish_reason"], "tool_calls")


    async def test_thanatos_fails_closed_when_native_tools_are_rejected(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, **kwargs):
                self.calls.append(dict(kwargs))
                raise RuntimeError("tools unsupported")

            def get_perf_stats(self, *, reset=False):
                return {}

        client = Client()
        text, _elapsed, native_call = await hydra_runtime._run_thanatos_step(
            llm_client=client,
            thanatos_messages=[{"role": "system", "content": "native"}],
            max_tokens=128,
            native_tools=[tool],
        )

        self.assertEqual(text, "")
        self.assertIsNone(native_call)
        self.assertEqual(len(client.calls), 1)
        self.assertEqual(client.calls[0]["tools"], [tool])

    async def test_thanatos_rejects_textual_tool_json_in_native_mode(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class Client:
            async def chat(self, **_kwargs):
                return _local_result(
                    '{"function":"read_file","arguments":{"path":"/tmp/a.txt"}}'
                )

            def get_perf_stats(self, *, reset=False):
                return {}

        text, _elapsed, native_call = await hydra_runtime._run_thanatos_step(
            llm_client=Client(),
            thanatos_messages=[{"role": "system", "content": "native"}],
            max_tokens=128,
            native_tools=[tool],
        )

        self.assertEqual(text, "")
        self.assertIsNone(native_call)

    async def test_spud_link_forwards_and_preserves_native_tool_calls(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {
                    "model": "test-model",
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "call_read",
                                "type": "function",
                                "function": {
                                    "name": "read_file",
                                    "arguments": {"path": "/tmp/a.txt"},
                                },
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                    "usage": {},
                }

        class Client:
            async def post(self, _url, *, json, headers, timeout):
                self.body = dict(json)
                return Response()

        client = helpers.SpudLinkLLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
            api_key="secret",
        )
        fake_http = Client()
        client._client = fake_http
        client._owns_http_client = False

        result = await client.chat(
            [{"role": "user", "content": "read the file"}],
            tools=[tool],
        )

        self.assertEqual(fake_http.body["tools"], [tool])
        self.assertEqual(result["finish_reason"], "tool_calls")
        self.assertEqual(
            result["message"]["tool_calls"][0]["function"]["name"],
            "read_file",
        )

    async def test_omitted_max_tokens_reaches_context_bounded_local_builders(self):
        for client in (
            helpers.LlamaCppLLMClientWrapper(model="test-model"),
        ):
            captured = {}

            def fake_chat(messages, *, timeout=None, **kwargs):
                captured.update(kwargs)
                return _local_result()

            with mock.patch.object(client, "_chat_sync", side_effect=fake_chat):
                await client.chat([{"role": "user", "content": "hello"}])

            self.assertIn("max_tokens", captured)
            self.assertIsNone(captured["max_tokens"])

    async def test_explicit_none_reaches_local_provider_builders(self):
        for client in (
            helpers.LlamaCppLLMClientWrapper(model="test-model"),
        ):
            captured = {}

            def fake_chat(messages, *, timeout=None, **kwargs):
                captured.update(kwargs)
                return _local_result()

            with mock.patch.object(client, "_chat_sync", side_effect=fake_chat):
                await client.chat(
                    [{"role": "user", "content": "hello"}],
                    max_tokens=None,
                )

            self.assertIn("max_tokens", captured)
            self.assertIsNone(captured["max_tokens"])


    async def test_local_llama_streams_without_forwarding_cache_metadata(self):
        client = helpers.LlamaCppLLMClientWrapper(
            model="test-model",
            llama_cpp_slot=-1,
        )
        captured = {}

        def fake_engine(
            model,
            messages,
            chat_kwargs,
            *,
            timeout=None,
            vision=False,
            slot_id=None,
            stream_callback=None,
            cancel_event=None,
        ):
            captured.update(
                {
                    "model": model,
                    "chat_kwargs": dict(chat_kwargs),
                    "slot_id": slot_id,
                    "vision": vision,
                    "cancel_event": cancel_event,
                }
            )
            stream_callback("o")
            stream_callback("k")
            return _local_result()

        chunks = []
        with (
            mock.patch.object(
                helpers, "_llama_cpp_engine_chat_completion", side_effect=fake_engine
            ),
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
        ):
            result = await client.chat(
                [{"role": "user", "content": "hello"}],
                cache_namespace="hydra:hermes:final",
                activity="chat",
                stream_callback=chunks.append,
            )

        self.assertEqual(result["message"]["content"], "ok")
        self.assertEqual(chunks, ["o", "k"])
        self.assertEqual(captured["slot_id"], 0)
        self.assertIsInstance(captured["cancel_event"], threading.Event)
        self.assertNotIn("cache_namespace", captured["chat_kwargs"])

    async def test_local_llama_explicit_slot_is_not_remapped_by_role(self):
        client = helpers.LlamaCppLLMClientWrapper(
            model="test-model",
            llama_cpp_slot=0,
        )
        captured = {}

        def fake_engine(
            model,
            messages,
            chat_kwargs,
            *,
            timeout=None,
            vision=False,
            slot_id=None,
            stream_callback=None,
            cancel_event=None,
        ):
            captured["slot_id"] = slot_id
            return _local_result()

        with (
            mock.patch.object(
                helpers, "_llama_cpp_engine_chat_completion", side_effect=fake_engine
            ),
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
        ):
            await client.chat(
                [{"role": "user", "content": "hello"}],
                cache_namespace="hydra:hermes:final",
            )

        self.assertEqual(captured["slot_id"], 0)

    async def test_remote_llama_accepts_stream_hook_without_leaking_metadata(self):
        client = helpers.LlamaCppRemoteLLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        captured = {}

        def fake_chat(messages, *, timeout=None, **kwargs):
            captured.update(kwargs)
            kwargs["_stream_callback"]("ok")
            return _local_result()

        chunks = []
        with mock.patch.object(client, "_chat_sync", side_effect=fake_chat):
            result = await client.chat(
                [{"role": "user", "content": "hello"}],
                cache_namespace="hydra:hermes:final",
                activity="chat",
                stream_callback=chunks.append,
            )

        self.assertEqual(result["message"]["content"], "ok")
        self.assertEqual(chunks, ["ok"])
        self.assertEqual(captured["_cache_namespace"], "hydra:hermes:final")
        self.assertNotIn("cache_namespace", captured)

    def test_remote_llama_explicit_slot_is_sent_without_role_remapping(self):
        client = helpers.LlamaCppRemoteLLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
            llama_cpp_slot=0,
        )
        captured = {}

        def fake_post(_host, path, payload, **_kwargs):
            if path == "/apply-template":
                return {"prompt": "prompt"}
            captured.update(payload)
            return {
                "content": "ok",
                "tokens_evaluated": 1,
                "timings": {"predicted_n": 1},
            }

        with (
            mock.patch.object(client, "_ensure_remote_mode", return_value="single"),
            mock.patch.object(helpers, "_llama_cpp_slot_count", return_value=2),
            mock.patch.object(
                helpers, "_llama_cpp_native_json_post", side_effect=fake_post
            ),
        ):
            result = client._chat_sync(
                [{"role": "user", "content": "hello"}],
                _cache_namespace="hydra:hermes:final",
            )

        self.assertEqual(result["message"]["content"], "ok")
        self.assertTrue(captured["cache_prompt"])
        self.assertEqual(captured["id_slot"], 0)


    async def test_openai_compatible_consumes_cache_metadata(self):
        class Completions:
            def __init__(self):
                self.kwargs = {}

            async def create(self, **kwargs):
                self.kwargs = dict(kwargs)
                message = SimpleNamespace(role="assistant", content="ok")
                return SimpleNamespace(
                    model="test-model",
                    choices=[SimpleNamespace(message=message)],
                    usage=SimpleNamespace(
                        prompt_tokens=2,
                        completion_tokens=1,
                        total_tokens=3,
                    ),
                )

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        wrapper.client = SimpleNamespace(
            chat=SimpleNamespace(completions=completions)
        )
        result = await wrapper.chat(
            [{"role": "user", "content": "hello"}],
            cache_namespace="hydra:astraeus",
            activity="planning",
        )

        self.assertEqual(result["message"]["content"], "ok")
        self.assertNotIn("cache_namespace", completions.kwargs)
        self.assertNotIn("activity", completions.kwargs)
        self.assertNotIn("max_tokens", completions.kwargs)

    async def test_openai_compatible_native_stream_callback(self):
        class Stream:
            def __aiter__(self):
                async def events():
                    for text in ("o", "k"):
                        yield SimpleNamespace(
                            model="test-model",
                            choices=[
                                SimpleNamespace(
                                    delta=SimpleNamespace(content=text)
                                )
                            ],
                            usage=None,
                        )

                return events()

        class Completions:
            async def create(self, **kwargs):
                self.kwargs = dict(kwargs)
                return Stream()

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        wrapper.client = SimpleNamespace(
            chat=SimpleNamespace(completions=completions)
        )
        chunks = []
        result = await wrapper.chat(
            [{"role": "user", "content": "hello"}],
            stream_callback=chunks.append,
            cache_namespace="hydra:hermes:chat",
        )

        self.assertTrue(completions.kwargs["stream"])
        self.assertEqual(chunks, ["o", "k"])
        self.assertEqual(result["message"]["content"], "ok")

    async def test_openai_compatible_stream_rejection_falls_back(self):
        class Completions:
            def __init__(self):
                self.calls = []

            async def create(self, **kwargs):
                self.calls.append(dict(kwargs))
                if kwargs.get("stream"):
                    raise RuntimeError("streaming unsupported")
                return SimpleNamespace(
                    model="test-model",
                    choices=[
                        SimpleNamespace(
                            message=SimpleNamespace(
                                role="assistant",
                                content="ok",
                            )
                        )
                    ],
                    usage=SimpleNamespace(
                        prompt_tokens=2,
                        completion_tokens=1,
                        total_tokens=3,
                    ),
                )

        completions = Completions()
        wrapper = helpers.LLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
        )
        wrapper.client = SimpleNamespace(
            chat=SimpleNamespace(completions=completions)
        )
        chunks = []
        result = await wrapper.chat(
            [{"role": "user", "content": "hello"}],
            stream_callback=chunks.append,
        )

        self.assertEqual(
            [call["stream"] for call in completions.calls],
            [True, False],
        )
        self.assertEqual(chunks, ["ok"])
        self.assertEqual(result["message"]["content"], "ok")

    async def test_spud_link_consumes_cache_metadata(self):
        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {
                    "model": "test-model",
                    "message": {"role": "assistant", "content": "ok"},
                    "usage": {
                        "prompt_tokens": 2,
                        "completion_tokens": 1,
                        "total_tokens": 3,
                    },
                }

        class Client:
            async def post(self, _url, *, json, headers, timeout):
                self.body = dict(json)
                self.headers = dict(headers)
                self.timeout = timeout
                return Response()

        client = helpers.SpudLinkLLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
            api_key="secret",
        )
        fake_http = Client()
        client._client = fake_http
        client._owns_http_client = False
        chunks = []
        result = await client.chat(
            [{"role": "user", "content": "hello"}],
            cache_namespace="hydra:hermes:chat",
            activity="chat",
            stream_callback=chunks.append,
        )

        self.assertEqual(result["message"]["content"], "ok")
        self.assertEqual(chunks, ["ok"])
        self.assertNotIn("cache_namespace", fake_http.body)
        self.assertNotIn("activity", fake_http.body)
        self.assertNotIn("max_tokens", fake_http.body)
        self.assertEqual(
            fake_http.body["metadata"]["tater_request_class"],
            "interactive",
        )
        self.assertEqual(fake_http.body["metadata"]["tater_activity"], "chat")

    async def test_spud_link_preserves_explicit_context_bounded_request(self):
        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {
                    "model": "test-model",
                    "message": {"role": "assistant", "content": "ok"},
                    "usage": {},
                }

        class Client:
            async def post(self, _url, *, json, headers, timeout):
                self.body = dict(json)
                return Response()

        client = helpers.SpudLinkLLMClientWrapper(
            host="http://127.0.0.1:1234",
            model="test-model",
            api_key="secret",
        )
        fake_http = Client()
        client._client = fake_http
        client._owns_http_client = False

        await client.chat(
            [{"role": "user", "content": "hello"}],
            max_tokens=None,
        )

        self.assertIn("max_tokens", fake_http.body)
        self.assertIsNone(fake_http.body["max_tokens"])

    async def test_spud_link_hub_distinguishes_omitted_and_explicit_null_max_tokens(self):
        import tateros_app

        class LLMClient:
            def __init__(self):
                self.calls = []

            async def chat(self, _messages, **kwargs):
                self.calls.append(dict(kwargs))
                return {
                    "model": "test-model",
                    "message": {"role": "assistant", "content": "ok"},
                }

            def get_perf_stats(self, *, reset=False):
                return {}

        class ClientContext:
            def __init__(self, client):
                self.client = client

            async def __aenter__(self):
                return self.client

            async def __aexit__(self, exc_type, exc, tb):
                return False

        client = LLMClient()
        omitted = tateros_app.OpenAIChatCompletionRequest(
            messages=[{"role": "user", "content": "hello"}],
        )
        explicit_null = tateros_app.OpenAIChatCompletionRequest(
            messages=[{"role": "user", "content": "hello"}],
            max_tokens=None,
        )

        with (
            mock.patch.object(
                tateros_app,
                "get_llm_client_from_env",
                side_effect=lambda **_kwargs: ClientContext(client),
            ),
            mock.patch.object(tateros_app, "_save_last_llm_stats"),
        ):
            await tateros_app._run_spud_link_native_llm_completion(
                omitted,
                omitted.messages,
            )
            await tateros_app._run_spud_link_native_llm_completion(
                explicit_null,
                explicit_null.messages,
            )

        self.assertNotIn("max_tokens", client.calls[0])
        self.assertIn("max_tokens", client.calls[1])
        self.assertIsNone(client.calls[1]["max_tokens"])

    async def test_spud_link_hub_forwards_and_returns_native_tool_calls(self):
        import tateros_app

        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class LLMClient:
            async def chat(self, _messages, **kwargs):
                self.kwargs = dict(kwargs)
                return {
                    "model": "test-model",
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "call_read",
                                "type": "function",
                                "function": {
                                    "name": "read_file",
                                    "arguments": {"path": "/tmp/a.txt"},
                                },
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                }

            def get_perf_stats(self, *, reset=False):
                return {}

        class ClientContext:
            def __init__(self, client):
                self.client = client

            async def __aenter__(self):
                return self.client

            async def __aexit__(self, exc_type, exc, tb):
                return False

        client = LLMClient()
        payload = tateros_app.OpenAIChatCompletionRequest(
            messages=[{"role": "user", "content": "read the file"}],
            tools=[tool],
            tool_choice="auto",
            parallel_tool_calls=False,
        )

        with (
            mock.patch.object(
                tateros_app,
                "get_llm_client_from_env",
                return_value=ClientContext(client),
            ),
            mock.patch.object(tateros_app, "_save_last_llm_stats"),
        ):
            result = await tateros_app._run_spud_link_native_llm_completion(
                payload,
                payload.messages,
            )

        self.assertEqual(client.kwargs["tools"], [tool])
        self.assertEqual(client.kwargs["tool_choice"], "auto")
        self.assertFalse(client.kwargs["parallel_tool_calls"])
        self.assertEqual(result["finish_reason"], "tool_calls")
        self.assertEqual(
            result["message"]["tool_calls"][0]["function"]["name"],
            "read_file",
        )

    async def test_openai_direct_endpoint_returns_native_tool_calls(self):
        import tateros_app

        tool = hydra_tool_index.native_function_tool(
            tool_id="read_file",
            description="Read one file.",
            usage='{"function":"read_file","arguments":{"path":"<path>"}}',
        )

        class LLMClient:
            async def chat(self, _messages, **kwargs):
                self.kwargs = dict(kwargs)
                return {
                    "model": "test-model",
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "choose the file tool",
                        "tool_calls": [
                            {
                                "id": "call_read",
                                "type": "function",
                                "function": {
                                    "name": "read_file",
                                    "arguments": {"path": "/tmp/a.txt"},
                                },
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                }

            def get_perf_stats(self, *, reset=False):
                return {}

        class ClientContext:
            def __init__(self, client):
                self.client = client

            async def __aenter__(self):
                return self.client

            async def __aexit__(self, exc_type, exc, tb):
                return False

        client = LLMClient()
        payload = tateros_app.OpenAIChatCompletionRequest(
            messages=[{"role": "user", "content": "read the file"}],
            tools=[tool],
        )

        with (
            mock.patch.object(
                tateros_app,
                "get_llm_client_from_env",
                return_value=ClientContext(client),
            ),
            mock.patch.object(tateros_app, "_save_last_llm_stats"),
        ):
            result = await tateros_app._run_tater_api_direct_completion(
                payload,
                payload.messages,
            )

        self.assertEqual(client.kwargs["tools"], [tool])
        choice = result["choices"][0]
        self.assertEqual(choice["finish_reason"], "tool_calls")
        self.assertEqual(
            choice["message"]["tool_calls"][0]["function"]["name"],
            "read_file",
        )
        self.assertEqual(
            choice["message"]["tool_calls"][0]["function"]["arguments"],
            '{"path":"/tmp/a.txt"}',
        )
        self.assertEqual(choice["message"]["reasoning_content"], "choose the file tool")

    async def test_tater_api_stream_keeps_reasoning_structured(self):
        import tateros_app

        completion = tateros_app._openai_chat_completion_response(
            content="Visible answer",
            reasoning_content="private work",
            model="test-model",
        )
        events = []
        async for event in tateros_app._stream_openai_chat_completion(completion):
            if event.startswith("data: {"):
                events.append(json.loads(event[6:].strip()))

        deltas = [event["choices"][0]["delta"] for event in events]
        self.assertIn({"reasoning_content": "private work"}, deltas)
        self.assertIn({"content": "Visible answer"}, deltas)
        self.assertFalse(
            any("private work" in str(delta.get("content") or "") for delta in deltas)
        )
        self.assertEqual(events[-1]["choices"][0]["finish_reason"], "stop")

    async def test_spud_link_endpoint_sets_node_queue_identity(self):
        import tateros_app

        captured = {}

        async def run_completion(_payload, _messages):
            captured.update(helpers._llm_request_context_snapshot())
            return {"ok": True}

        payload = tateros_app.OpenAIChatCompletionRequest(
            messages=[{"role": "user", "content": "hello"}],
        )
        node = {
            "id": "spud-game-room",
            "name": "Game Room",
            "role": tateros_app.SPUD_LINK_MODE_SPUDLET,
        }
        with (
            mock.patch.object(
                tateros_app,
                "_require_spud_link_node_request",
                return_value=({"mode": tateros_app.SPUD_LINK_MODE_HUB}, node),
            ),
            mock.patch.object(tateros_app, "_spud_link_touch_node_from_request"),
            mock.patch.object(tateros_app, "_spud_link_store_node"),
            mock.patch.object(
                tateros_app,
                "_run_spud_link_native_llm_completion",
                side_effect=run_completion,
            ),
            mock.patch.dict(
                os.environ,
                {"TATER_SPUD_LINK_LLM_QUEUE_TIMEOUT_SECONDS": ""},
                clear=False,
            ),
        ):
            result = await tateros_app.spud_link_tater_llm(payload, SimpleNamespace())

        self.assertEqual(result, {"ok": True})
        self.assertEqual(captured["kind"], "spudlet")
        self.assertEqual(captured["source_label"], "Spudlet - Game Room")
        self.assertEqual(captured["queue_key"], "spudlet:spud-game-room")
        self.assertEqual(captured["priority"], 0)
        self.assertEqual(captured["request_class"], "interactive")
        self.assertEqual(captured["queue_timeout"], 60.0)

    async def test_spud_link_endpoint_defers_background_model_work(self):
        import tateros_app

        captured = {}

        async def run_completion(_payload, _messages):
            captured.update(helpers._llm_request_context_snapshot())
            return {"ok": True}

        payload = tateros_app.OpenAIChatCompletionRequest(
            messages=[{"role": "user", "content": "summarize memory"}],
            metadata={
                "tater_request_class": "background",
                "tater_activity": "memory",
            },
        )
        node = {
            "id": "spud-game-room",
            "name": "Game Room",
            "role": tateros_app.SPUD_LINK_MODE_SPUDLET,
        }
        with (
            mock.patch.object(
                tateros_app,
                "_require_spud_link_node_request",
                return_value=({"mode": tateros_app.SPUD_LINK_MODE_HUB}, node),
            ),
            mock.patch.object(tateros_app, "_spud_link_touch_node_from_request"),
            mock.patch.object(tateros_app, "_spud_link_store_node"),
            mock.patch.object(
                tateros_app,
                "_run_spud_link_native_llm_completion",
                side_effect=run_completion,
            ),
            mock.patch.dict(
                os.environ,
                {"TATER_SPUD_LINK_BACKGROUND_LLM_QUEUE_TIMEOUT_SECONDS": ""},
                clear=False,
            ),
        ):
            result = await tateros_app.spud_link_tater_llm(payload, SimpleNamespace())

        self.assertEqual(result, {"ok": True})
        self.assertEqual(captured["request_class"], "background")
        self.assertEqual(captured["activity"], "memory")
        self.assertEqual(captured["priority"], 50)
        self.assertEqual(captured["queue_timeout"], 5.0)

    async def test_round_robin_is_role_affine_but_plain_calls_still_rotate(self):
        class Client:
            def __init__(self, name):
                self.name = name
                self.host = name
                self.model = name
                self.calls = 0

            async def chat(self, _messages, **_kwargs):
                self.calls += 1
                return {"message": {"role": "assistant", "content": self.name}}

        clients = [Client("a"), Client("b")]
        pool = helpers.RoundRobinLLMClientWrapper(
            clients=clients,
            pool_key="test-pool",
        )
        first = await pool.chat([], cache_namespace="hydra:hermes")
        second = await pool.chat([], cache_namespace="hydra:hermes")
        self.assertEqual(
            first["message"]["content"],
            second["message"]["content"],
        )

        plain_first = await pool.chat([])
        plain_second = await pool.chat([])
        self.assertNotEqual(
            plain_first["message"]["content"],
            plain_second["message"]["content"],
        )


class HydraRoleRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_beast_roles_inherit_base_when_no_dedicated_route_is_saved(self):
        class Redis:
            def get(self, key):
                if key == hydra_runtime.HYDRA_BEAST_MODE_ENABLED_KEY:
                    return "true"
                return ""

        base_client = SimpleNamespace(
            provider="llama_cpp",
            host="llama-cpp://local",
            model="test-model",
            api_key="",
            llama_cpp_slot=-1,
        )
        pool = await hydra_runtime._build_hydra_llm_client_pool(
            base_llm_client=base_client,
            redis_client=Redis(),
        )

        self.assertTrue(pool.beast_mode_enabled)
        for role in hydra_runtime.HYDRA_BEAST_CONFIG_ROLE_IDS:
            self.assertIs(pool.role_clients[role], base_client)


class PromptCacheLayoutTests(unittest.TestCase):
    def setUp(self):
        # Prompt layout does not depend on the host's live Redis profile.
        for name, value in (("get_tater_name", ("Tater", "Totterson")), ("get_tater_personality", "")):
            patcher = mock.patch.object(hydra_runtime, name, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_native_tool_schema_is_inferred_from_legacy_usage(self):
        tool = hydra_tool_index.native_function_tool(
            tool_id="send_message",
            description="Send one message.",
            usage=(
                '{"function":"send_message","arguments":'
                '{"message":"<text>","platform":"discord|telegram",'
                '"thread":"<optional thread>"}}'
            ),
        )

        parameters = tool["function"]["parameters"]
        self.assertEqual(tool["function"]["name"], "send_message")
        self.assertEqual(parameters["properties"]["platform"]["enum"], ["discord", "telegram"])
        self.assertEqual(parameters["required"], ["message", "platform"])

    def test_common_local_tool_wrapper_is_normalized(self):
        tools = [
            hydra_tool_index.native_function_tool(
                tool_id="read_file",
                description="Read one file.",
                usage='{"function":"read_file","arguments":{"path":"<path>"}}',
            )
        ]

        calls = helpers._native_tool_calls_from_text(
            '<tool_call>{"name":"read_file","arguments":{"path":"/tmp/a.txt"}}</tool_call>',
            tools,
        )

        self.assertEqual(calls[0]["function"]["name"], "read_file")
        self.assertEqual(calls[0]["function"]["arguments"], {"path": "/tmp/a.txt"})

    def test_gemma_control_token_tool_wrappers_are_normalized(self):
        tools = [
            hydra_tool_index.native_function_tool(
                tool_id="read_file",
                description="Read one file.",
                usage='{"function":"read_file","arguments":{"path":"<path>"}}',
            )
        ]

        function_gemma = helpers._native_tool_calls_from_text(
            "<start_function_call>call:read_file{path:<escape>/tmp/a.txt<escape>}<end_function_call>",
            tools,
        )
        gemma_four = helpers._native_tool_calls_from_text(
            '<|tool_call>call:read_file{path:<|"|>/tmp/b.txt<|"|>}<tool_call|>',
            tools,
        )

        self.assertEqual(
            function_gemma[0]["function"]["arguments"],
            {"path": "/tmp/a.txt"},
        )
        self.assertEqual(
            gemma_four[0]["function"]["arguments"],
            {"path": "/tmp/b.txt"},
        )

    def test_processor_native_response_parser_is_used_when_available(self):
        tools = [
            hydra_tool_index.native_function_tool(
                tool_id="read_file",
                description="Read one file.",
                usage='{"function":"read_file","arguments":{"path":"<path>"}}',
            )
        ]

        class Parser:
            def parse_response(self, _text):
                return {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "function": {
                                "name": "read_file",
                                "arguments": {"path": "/tmp/a.txt"},
                            }
                        }
                    ],
                }

        calls = helpers._native_tool_calls_from_parser("model-specific output", tools, Parser())

        self.assertEqual(calls[0]["function"]["name"], "read_file")
        self.assertEqual(calls[0]["function"]["arguments"], {"path": "/tmp/a.txt"})

    def test_native_thanatos_prompt_uses_provider_interface(self):
        prompt = hydra_prompts.thanatos_native_tools_system_prompt(
            platform="webui",
            ascii_only_platforms=(),
        )

        self.assertIn("native function supplied", prompt)
        self.assertIn("Do not emit a textual JSON imitation", prompt)
        self.assertNotIn('{"function":"tool_id"', prompt)

    def test_native_astraeus_prompts_leave_json_formatting_to_schema(self):
        planner = hydra_prompts.astraeus_native_system_prompt(platform="webui")
        reviewer = hydra_prompts.astraeus_plan_review_native_system_prompt(platform="webui")

        self.assertIn("resolve this turn against any structured pending interaction", planner)
        self.assertNotIn("strict JSON", planner)
        self.assertNotIn('{"mode":"chat|execute"', planner)
        self.assertIn("execution-plan quality review", reviewer)
        self.assertNotIn("strict JSON", reviewer)
        self.assertNotIn('{"goal":"clear goal"', reviewer)

    def test_astraeus_prompt_is_compact_and_keeps_critical_routing_rules(self):
        prompt = hydra_prompts.astraeus_system_prompt(platform="webui")

        self.assertLess(len(prompt), 3200)
        for required in (
            "payload.current_user_message",
            "payload.route_lock",
            "pending_interaction",
            "action_offer",
            "available_tool_ids in the execution catalog",
            "websearch",
            "download_file",
            "send_message",
        ):
            self.assertIn(required, prompt)

    def test_astraeus_native_failure_does_not_retry_a_legacy_prompt(self):
        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, **kwargs):
                self.calls.append(dict(kwargs))
                raise TypeError("tools unsupported")

            def get_perf_stats(self, *, reset=False):
                return {}

        client = Client()
        result = asyncio.run(
            hydra_runtime._run_astraeus_plan(
                llm_client=client,
                platform="webui",
                current_user_text="Research the topic",
                turn_request_text="Research the topic",
                topic_seed="",
                topic_shift_seed=False,
                history=[],
                prior_state=None,
                pending_interaction=None,
                memory_context=None,
                capability_catalog="websearch: research the web",
                available_tool_ids={"websearch"},
                platform_preamble="",
            )
        )

        self.assertEqual(result["mode"], "unknown")
        self.assertEqual(result["steps"], [])
        self.assertEqual(len(client.calls), 1)
        self.assertIn("tools", client.calls[0])
        self.assertNotIn("strict JSON", client.calls[0]["messages"][0]["content"])

    def test_astraeus_semantically_resolves_structured_pending_interaction(self):
        pending = {
            "kind": "clarification",
            "goal": "Play music for the user",
            "tool_hint": "play_music",
            "known_details": ["music playback was requested"],
            "missing_details": ["artist"],
            "choices": ["Stick Figure", "Martin O'Donnell"],
            "question": "Which artist would you like?",
        }
        decision = {
            "mode": "clarify",
            "relation": "confirm",
            "goal": "Play music for the user",
            "question": "Which artist would you like: Stick Figure or Martin O'Donnell?",
            "pending_interaction": pending,
            "steps": [],
        }

        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, **kwargs):
                self.calls.append(dict(kwargs))
                function_name = kwargs["tools"][0]["function"]["name"]
                return {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "call_plan",
                                "type": "function",
                                "function": {"name": function_name, "arguments": decision},
                            }
                        ],
                    }
                }

            def get_perf_stats(self, *, reset=False):
                return {}

        client = Client()
        result = asyncio.run(
            hydra_runtime._run_astraeus_plan(
                llm_client=client,
                platform="voice_core",
                current_user_text="Sounds good, you're the best.",
                turn_request_text="Sounds good, you're the best.",
                topic_seed="",
                topic_shift_seed=False,
                history=[{"role": "assistant", "content": "Want me to put on some music?"}],
                prior_state=None,
                pending_interaction=pending,
                memory_context=None,
                capability_catalog="play_music: play requested music",
                available_tool_ids={"play_music"},
                platform_preamble="",
            )
        )

        self.assertEqual(result["mode"], "clarify")
        self.assertEqual(result["relation"], "confirm")
        self.assertEqual(result["pending_interaction"]["tool_hint"], "play_music")
        payload = json.loads(client.calls[0]["messages"][-1]["content"])
        self.assertEqual(payload["pending_interaction"]["missing_details"], ["artist"])

    def test_astraeus_owns_chat_action_offer_tool_state(self):
        pending = {
            "kind": "action_offer",
            "goal": "Play relaxing music for the user",
            "tool_hint": "play_music",
            "known_details": ["the user is relaxing"],
            "missing_details": ["music choice"],
            "choices": ["reggae", "score music"],
            "question": "Would you like reggae or score music?",
        }
        decision = {
            "mode": "chat",
            "relation": "chat",
            "goal": "Respond naturally and optionally offer relaxing music",
            "question": "",
            "pending_interaction": pending,
            "steps": [],
        }

        class Client:
            async def chat(self, **kwargs):
                function_name = kwargs["tools"][0]["function"]["name"]
                return {
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "call_plan",
                                "type": "function",
                                "function": {"name": function_name, "arguments": decision},
                            }
                        ],
                    }
                }

            def get_perf_stats(self, *, reset=False):
                return {}

        result = asyncio.run(
            hydra_runtime._run_astraeus_plan(
                llm_client=Client(),
                platform="webui",
                current_user_text="I'm just relaxing.",
                turn_request_text="I'm just relaxing.",
                topic_seed="",
                topic_shift_seed=False,
                history=[],
                prior_state=None,
                pending_interaction=None,
                memory_context=None,
                capability_catalog="play_music: play requested music",
                available_tool_ids={"play_music"},
                platform_preamble="",
            )
        )

        self.assertEqual(result["mode"], "chat")
        self.assertEqual(result["pending_interaction"]["tool_hint"], "play_music")
        self.assertEqual(result["steps"], [])

    def test_chat_response_words_astraeus_pending_interaction_without_tool_metadata(self):
        pending = {
            "kind": "action_offer",
            "goal": "Play music for the user",
            "tool_hint": "play_music",
            "known_details": ["genre can be reggae or score music"],
            "missing_details": ["music choice"],
            "choices": ["reggae", "score music"],
            "question": "Would you like reggae or score music?",
        }
        response_text = "Want me to put on some reggae or score music?"

        class Client:
            def __init__(self):
                self.call_count = 0
                self.calls = []

            async def chat(self, **kwargs):
                self.call_count += 1
                self.calls.append(dict(kwargs))
                callback = kwargs.get("stream_callback")
                if callable(callback):
                    callback(response_text)
                return _local_result(response_text)

        streamed = []
        client = Client()
        with mock.patch.object(hydra_runtime, "get_tater_name", return_value=("Tater", "")):
            result = asyncio.run(
                hydra_runtime._run_chat_fallback_reply(
                    llm_client=client,
                    platform="voice_core",
                    user_text="I'm relaxing.",
                    history=[],
                    registry={},
                    enabled_predicate=None,
                    redis_client=None,
                    memory_context_message="",
                    pending_interaction=pending,
                    platform_preamble="",
                    max_history_items=6,
                    max_tokens=360,
                    stream_callback=streamed.append,
                )
            )

        self.assertEqual(result["text"], response_text)
        self.assertEqual(result["pending_interaction"]["kind"], "action_offer")
        self.assertEqual(result["pending_interaction"]["tool_hint"], "play_music")
        self.assertEqual(result["pending_interaction"]["choices"], ["reggae", "score music"])
        self.assertEqual(streamed, [response_text])
        self.assertEqual(client.call_count, 1)
        prompt_text = "\n".join(
            str(message.get("content") or "")
            for message in client.calls[0]["messages"]
        )
        self.assertIn("Play music for the user", prompt_text)
        self.assertNotIn("play_music", prompt_text)
        self.assertNotIn("Available execution catalog", prompt_text)

    def test_chat_response_omits_tool_payload_without_pending_action(self):
        response_text = "Chillen sounds good."

        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, **kwargs):
                self.calls.append(dict(kwargs))
                return _local_result(response_text)

        client = Client()
        debug = {}
        result = asyncio.run(
            hydra_runtime._run_chat_fallback_reply(
                llm_client=client,
                platform="webui",
                user_text="chillen",
                history=[],
                registry={},
                enabled_predicate=None,
                redis_client=None,
                memory_context_message="",
                pending_interaction=None,
                platform_preamble="",
                max_history_items=6,
                max_tokens=360,
                debug_out=debug,
            )
        )

        self.assertEqual(result["text"], response_text)
        self.assertIsNone(result["pending_interaction"])
        self.assertFalse(debug["pending_action_offer"])
        prompt_text = "\n".join(
            str(message.get("content") or "")
            for message in client.calls[0]["messages"]
        )
        self.assertNotIn("optional conversational action offer", prompt_text)
        self.assertNotIn("available_capabilities", prompt_text)
        messages = client.calls[0]["messages"]
        self.assertNotIn("Current Local Date and Time", messages[0]["content"])
        self.assertTrue(messages[-2]["content"].startswith("Current Local Date and Time: "))

    def test_chat_exact_datetime_context_is_late_for_every_turn(self):
        class Client:
            def __init__(self):
                self.calls = []

            async def chat(self, **kwargs):
                self.calls.append(dict(kwargs))
                return _local_result("It is 10:30 PM.")

        client = Client()
        result = asyncio.run(
            hydra_runtime._run_chat_fallback_reply(
                llm_client=client,
                platform="webui",
                user_text="what time is it",
                history=[{"role": "user", "content": "hello"}, {"role": "assistant", "content": "Hi!"}],
                registry={},
                enabled_predicate=None,
                redis_client=None,
                memory_context_message="Dynamic memory context",
                pending_interaction=None,
                platform_preamble="",
                max_history_items=6,
                max_tokens=360,
            )
        )

        self.assertEqual(result["text"], "It is 10:30 PM.")
        messages = client.calls[0]["messages"]
        self.assertNotIn("Current Local Date and Time", messages[0]["content"])
        self.assertEqual(messages[1:3], [
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "Hi!"},
        ])
        self.assertEqual(messages[-3], {"role": "system", "content": "Dynamic memory context"})
        self.assertTrue(messages[-2]["content"].startswith("Current Local Date and Time: "))
        self.assertEqual(messages[-1], {"role": "user", "content": "what time is it"})

    def test_spud_link_chat_failure_reports_the_connection_problem(self):
        class Client:
            provider = "spud_link"
            host = "http://main-tater:8501"

            async def chat(self, **_kwargs):
                raise RuntimeError("Spud Link model request timed out")

        result = asyncio.run(
            hydra_runtime._run_chat_fallback_reply(
                llm_client=Client(),
                platform="voice_core",
                user_text="hello",
                history=[],
                registry={},
                enabled_predicate=None,
                redis_client=None,
                memory_context_message="",
                pending_interaction=None,
                platform_preamble="",
                max_history_items=6,
                max_tokens=360,
            )
        )

        self.assertEqual(
            result["text"],
            "I couldn't reach the main Tater's model just now. "
            "Please try again in a moment.",
        )
        self.assertIsNone(result["pending_interaction"])

    def test_provider_message_sanitizer_preserves_standard_tool_arguments(self):
        arguments = '{"path":"/tmp/a.txt"}'
        messages = helpers._sanitize_chat_messages(
            [
                {"role": "system", "content": "Use tools."},
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_read",
                            "type": "function",
                            "function": {
                                "name": "read_file",
                                "arguments": arguments,
                            },
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_read",
                    "content": "file contents",
                },
            ]
        )

        self.assertEqual(messages[1]["tool_calls"][0]["function"]["arguments"], arguments)
        self.assertEqual(messages[2]["tool_call_id"], "call_read")

    def test_static_chat_prompt_excludes_volatile_date_and_clock(self):
        prompt = hydra_prompts.chat_fallback_system_prompt(
            platform="webui",
            platform_label="Web UI",
            first_name="Tater",
            last_name="Totterson",
            personality="friendly",
            ascii_only_platforms=(),
        )
        self.assertNotIn("Current Date:", prompt)
        self.assertNotIn("Current Local Date and Time", prompt)

    def test_static_execution_prompt_excludes_volatile_date_and_clock(self):
        prompt = hydra_prompts.thanatos_native_tools_system_prompt(
            platform="webui",
            ascii_only_platforms=(),
        )
        self.assertNotIn("Current Date:", prompt)
        self.assertNotIn("Current Local Date and Time", prompt)

    def test_dynamic_datetime_context_is_always_complete(self):
        context = hydra_runtime._current_datetime_context_message()
        self.assertTrue(context.startswith("Current Local Date and Time: "))
        self.assertRegex(context, r" at \d{2}:\d{2} [AP]M \S+$")


class SpecificProgressPromptTests(unittest.IsolatedAsyncioTestCase):
    async def test_progress_payload_includes_action_arguments_and_voice_target(self):
        class Client:
            def __init__(self):
                self.messages = []

            async def chat(self, **kwargs):
                self.messages = list(kwargs.get("messages") or [])
                return _local_result("I'm setting a 10-second timer on the kitchen Echo Show.")

        client = Client()
        text, payload = await hydra_runtime._tool_start_progress(
            llm_client=client,
            platform="voice_core",
            tool_call={
                "function": "voicepe_remote_timer",
                "arguments": {
                    "query": "set a timer for 10 seconds",
                    "api_token": "do-not-expose",
                },
            },
            round_request_text="Set a timer for 10 seconds",
            current_plan_step={
                "id": "s1",
                "nl": "Set a 10-second timer on the kitchen Echo Show",
            },
            completed_steps_count=0,
            total_plan_steps=1,
            target_context={"device": "Kitchen Echo Show", "area": "Kitchen"},
        )

        prompt_payload = json.loads(client.messages[-1]["content"])
        self.assertEqual(text, "I'm setting a 10-second timer on the kitchen Echo Show.")
        self.assertEqual(prompt_payload["arguments"]["query"], "set a timer for 10 seconds")
        self.assertNotIn("api_token", prompt_payload["arguments"])
        self.assertEqual(prompt_payload["target_context"]["device"], "Kitchen Echo Show")
        self.assertEqual(payload["instruction"], "Set a 10-second timer on the kitchen Echo Show")


class DeterministicStateUpdateTests(unittest.IsolatedAsyncioTestCase):
    class Client:
        def __init__(self, response_state=None):
            self.calls = 0
            self.response_state = response_state or {}

        async def chat(self, **kwargs):
            self.calls += 1
            function_name = kwargs["tools"][0]["function"]["name"]
            return {
                "message": {
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_state",
                            "type": "function",
                            "function": {
                                "name": function_name,
                                "arguments": self.response_state,
                            },
                        }
                    ],
                }
            }

    @staticmethod
    def _short(value, *, limit=0):
        text = " ".join(str(value or "").split())
        return text[:limit] if limit else text

    @classmethod
    def _normalize(cls, state, fallback_goal):
        source = dict(state) if isinstance(state, dict) else {}
        source.setdefault("goal", fallback_goal)
        source.setdefault("plan", [])
        source.setdefault("plan_steps", [])
        source.setdefault("facts", [])
        source.setdefault("open_questions", [])
        source.setdefault("next_step", "")
        source.setdefault("tool_history", [])
        source.setdefault("result_memory", [])
        return source

    @classmethod
    async def _update(cls, *, client, prior_state, step, tool_result, mode_out):
        return await hydra_doer_state.run_thanatos_state_update(
            llm_client=client,
            platform="webui",
            user_request=str(step.get("nl") or "Complete the step"),
            prior_state=prior_state,
            tool_call={"function": "homeassistant_control", "arguments": {"entity": "light.kitchen"}},
            tool_result=tool_result,
            max_tokens=None,
            structured_plan_step=step,
            mode_out=mode_out,
            normalize_agent_state_fn=lambda state, fallback_goal: cls._normalize(state, fallback_goal),
            configured_thanatos_max_tokens_fn=lambda: 128,
            coerce_text_fn=lambda value: str(value or ""),
            first_json_object_fn=lambda text: json.loads(text) if text else None,
            state_add_line_fn=lambda items, line, max_items: hydra_doer_state.state_add_line(
                items,
                line,
                max_items=max_items,
                short_text_fn=cls._short,
            ),
            tool_history_line_fn=lambda call, result: hydra_doer_state.tool_history_line(
                tool_call=call,
                tool_result=result,
                short_text_fn=cls._short,
            ),
            short_text_fn=cls._short,
            is_low_information_text_fn=lambda value: str(value or "").strip().lower()
            in {"", "done", "completed", "ok", "success"},
            state_list_fn=lambda values, max_items, item_limit: [
                cls._short(item, limit=item_limit) for item in (values or [])
            ][:max_items],
        )

    async def test_successful_matching_step_skips_state_llm(self):
        step = {
            "id": "s1",
            "intent": "Turn on the kitchen light",
            "nl": "Turn on the kitchen light",
            "tool_hint": "homeassistant_control",
        }
        prior_state = self._normalize(
            {
                "goal": "Prepare the kitchen",
                "plan_steps": [step, {"id": "s2", "intent": "Set temperature", "nl": "Set temperature"}],
                "open_questions": ["old blocker"],
            },
            "Prepare the kitchen",
        )
        client = self.Client()
        mode = {}

        updated = await self._update(
            client=client,
            prior_state=prior_state,
            step=step,
            tool_result={"ok": True, "summary_for_user": "The kitchen light is now on."},
            mode_out=mode,
        )

        self.assertEqual(client.calls, 0)
        self.assertEqual(mode, {"mode": "deterministic"})
        self.assertIn("The kitchen light is now on.", updated["facts"])
        self.assertEqual(updated["open_questions"], [])
        self.assertTrue(any("homeassistant_control:ok" in row for row in updated["tool_history"]))
        self.assertEqual(updated["plan_steps"], prior_state["plan_steps"])

    async def test_low_information_success_uses_state_llm(self):
        step = {
            "id": "s1",
            "intent": "Look up the requested value",
            "nl": "Look up the requested value",
            "tool_hint": "homeassistant_control",
        }
        prior_state = self._normalize({"goal": "Look something up", "plan_steps": [step]}, "Look something up")
        client = self.Client(
            {
                "goal": "Look something up",
                "plan": [],
                "facts": ["The model reviewed the ambiguous result."],
                "open_questions": [],
                "next_step": "",
                "tool_history": [],
            }
        )
        mode = {}

        updated = await self._update(
            client=client,
            prior_state=prior_state,
            step=step,
            tool_result={"ok": True, "summary_for_user": "Done"},
            mode_out=mode,
        )

        self.assertEqual(client.calls, 1)
        self.assertEqual(mode, {"mode": "llm"})
        self.assertIn("The model reviewed the ambiguous result.", updated["facts"])

    async def test_failed_step_uses_state_llm(self):
        step = {
            "id": "s1",
            "intent": "Turn on the kitchen light",
            "nl": "Turn on the kitchen light",
            "tool_hint": "homeassistant_control",
        }
        prior_state = self._normalize({"goal": "Prepare the kitchen", "plan_steps": [step]}, "Prepare the kitchen")
        client = self.Client()
        mode = {}

        updated = await self._update(
            client=client,
            prior_state=prior_state,
            step=step,
            tool_result={"ok": False, "summary_for_user": "The device is offline.", "errors": ["offline"]},
            mode_out=mode,
        )

        self.assertEqual(client.calls, 1)
        self.assertEqual(mode, {"mode": "llm"})
        self.assertIn("offline", updated["open_questions"])


class TelemetryTests(unittest.TestCase):
    def test_ledger_keeps_parallel_stage_timings_separate(self):
        class Redis:
            def __init__(self):
                self.rows = []

            def rpush(self, _key, payload):
                self.rows.append(payload)

            def ltrim(self, *_args):
                return None

        import json

        redis = Redis()
        hydra_ledger.write_hydra_ledger(
            redis_client=redis,
            platform="webui",
            scope="session:test",
            turn_id="turn",
            llm="test",
            user_message="hello",
            planned_tool=None,
            validation_status={},
            tool_result=None,
            checker_action="FINAL_ANSWER",
            planner_ms=100,
            astraeus_route_ms=80,
            thanatos_ms=200,
            progress_ms=30,
            state_update_ms=40,
            state_update_deterministic_count=3,
            state_update_llm_count=1,
            tool_ms=300,
            reasoning_traces=[
                {
                    "role": "hermes_chat",
                    "label": "Hermes conversation",
                    "summary": "Checked the available context.",
                    "content": "I should compare the available context before answering.",
                }
            ],
            compact_tool_ref_fn=lambda _value: None,
            validation_status_for_ledger_fn=lambda **_kwargs: {},
            short_text_fn=lambda value, limit=0: str(value or "")[:limit or None],
            compact_agent_state_json_fn=lambda *_args, **_kwargs: "{}",
            agent_state_hash_fn=lambda *_args, **_kwargs: "",
            configured_max_ledger_items_fn=lambda _redis: 10,
            schema_version="3",
            agent_state_ledger_max_chars=100,
            allowed_planner_kinds=("answer",),
            turn_branch="clarify",
            pending_interaction={
                "kind": "clarification",
                "goal": "Play music",
                "tool_hint": "play_music",
                "missing_details": ["artist"],
            },
        )
        row = json.loads(redis.rows[0])
        self.assertEqual(row["planner_ms"], 100)
        self.assertEqual(row["thanatos_ms"], 200)
        self.assertEqual(row["progress_ms"], 30)
        self.assertEqual(row["state_update_ms"], 40)
        self.assertEqual(row["state_update_deterministic_count"], 3)
        self.assertEqual(row["state_update_llm_count"], 1)
        self.assertEqual(row["turn_branch"], "clarify")
        self.assertEqual(row["pending_interaction"]["missing_details"], ["artist"])
        self.assertEqual(row["reasoning_summary"], "Checked the available context.")
        self.assertEqual(row["reasoning_traces"][0]["role"], "hermes_chat")
        self.assertIn("compare the available context", row["reasoning_traces"][0]["content"])


class HuggingFaceDownloadProgressTests(unittest.TestCase):
    def test_worker_heartbeat_does_not_reset_measured_download_progress(self):
        import tateros_app

        callback = tateros_app._hf_llm_warmup_progress_callback("llama_cpp", "owner/model::model.gguf")
        with (
            mock.patch.object(tateros_app, "_hf_llm_warmup_cancel_requested", return_value=False),
            mock.patch.object(
                tateros_app,
                "_hf_llm_warmup_download_bar_updates",
                return_value={
                    "progress": 40.0,
                    "download_progress": 50.0,
                    "download_bytes": 50,
                    "download_total_bytes": 100,
                },
            ),
            mock.patch.object(tateros_app, "_hf_llm_warmup_update_item") as update_item,
        ):
            callback(
                {
                    "event": "update",
                    "stage": "download",
                    "id": "cache-monitor:model",
                    "source": "cache_monitor",
                    "description": "model.gguf",
                    "unit": "B",
                    "completed": 50,
                    "total": 100,
                    "progress": 50,
                }
            )
            callback(
                {
                    "event": "heartbeat",
                    "stage": "download",
                    "id": "worker:model",
                    "source": "worker",
                    "description": "Downloading model.gguf",
                    "progress": 0,
                }
            )

        measured = update_item.call_args_list[0].args[2]
        heartbeat = update_item.call_args_list[1].args[2]
        self.assertEqual(measured["progress"], 40.0)
        self.assertEqual(measured["download_progress"], 50.0)
        self.assertEqual(heartbeat["status"], "downloading")
        self.assertEqual(heartbeat["stage"], "download")
        self.assertNotIn("progress", heartbeat)
        self.assertNotIn("message", heartbeat)


class SpudLinkStreamingTests(unittest.IsolatedAsyncioTestCase):
    async def _collect_events(self, callback_chunks):
        import tateros_app

        async def fake_completion(*_args, **kwargs):
            callback = kwargs.get("response_callback")
            if callable(callback):
                for chunk in callback_chunks:
                    callback(chunk)
            return {"content": "".join(callback_chunks), "artifacts": []}

        with (
            mock.patch.object(
                tateros_app,
                "_run_spud_link_native_hydra_completion",
                side_effect=fake_completion,
            ),
            mock.patch.object(tateros_app, "_save_little_spud_active_run"),
            mock.patch.object(tateros_app, "_save_little_spud_history"),
            mock.patch.object(tateros_app, "_clear_little_spud_active_run"),
            mock.patch.object(
                tateros_app,
                "_spud_link_follow_up_decision",
                new=mock.AsyncMock(return_value={}),
            ),
        ):
            stream = tateros_app._stream_spud_link_tater_completion(
                payload=SimpleNamespace(),
                messages=[{"role": "user", "content": "hello"}],
                tools_enabled=True,
                request=SimpleNamespace(),
                platform="little_spud",
                origin_override={},
                scope_override="little-spud:test",
                platform_preamble="Little Spud test.",
                context_extra={},
                little_spud_identity={"scope": "little-spud:test"},
                spud_owner="test-pairing",
            )
            return [event async for event in stream]

    async def test_spud_link_emits_real_chunks_before_final_message(self):
        events = await self._collect_events(["hel", "lo"])

        chunk_index = next(
            index
            for index, event in enumerate(events)
            if "event: tater.response_chunk" in event
        )
        message_index = next(
            index
            for index, event in enumerate(events)
            if "event: tater.message" in event
        )

        self.assertLess(chunk_index, message_index)
        self.assertIn('"chunk": "hello"', events[chunk_index])

    async def test_spud_link_keeps_one_shot_provider_reply_atomic(self):
        events = await self._collect_events(["complete response"])

        self.assertFalse(
            any("event: tater.response_chunk" in event for event in events)
        )
        self.assertTrue(any("event: tater.message" in event for event in events))


class ChatRuntimeReuseTests(unittest.TestCase):
    def test_terminal_progress_updates_job_without_saving_chat_messages(self):
        import tateros_app

        manager = tateros_app.ChatJobManager()

        async def fake_process_message(**kwargs):
            callback = kwargs["wait_callback"]
            callback("run_terminal_task", None, "Initial model wait", {})
            callback("run_terminal_task", None, "Checking disk usage.", {"phase": "spudex_action"})
            callback("run_terminal_task", None, "Checking disk usage.", {"phase": "spudex_action"})
            callback("run_terminal_task", None, "Late initial notice", {})
            callback("run_terminal_task", None, "SSH authentication failed.", {"phase": "spudex_step_result"})
            return {"responses": ["Please check the SSH credentials."]}

        try:
            with (
                mock.patch.object(tateros_app, "_process_message", side_effect=fake_process_message),
                mock.patch.object(tateros_app, "_save_chat_message") as save_message,
            ):
                job_id = manager.create_job(user_name="User", message="Check disk usage.", session_id="session")["job_id"]
                manager.jobs[job_id]["future"].result(timeout=3)
                save_message.assert_called_once()
                self.assertEqual(save_message.call_args.args[2], "Please check the SSH credentials.")

            event_queue = manager.get_event_queue(job_id)
            events = []
            while not event_queue.empty():
                events.append(event_queue.get_nowait())
            progress = [event["progress"] for event in events if event["type"] == "terminal_progress"]
            self.assertEqual(progress, [
                {"text": "Starting Terminal.", "revision": 1},
                {"text": "Checking disk usage.", "revision": 2},
                {"text": "SSH authentication failed.", "revision": 3},
            ])
            self.assertNotIn("waiting", [event["type"] for event in events])
            self.assertEqual(manager.get_snapshot(job_id)["terminal_progress"], progress[-1])
            self.assertEqual(events[-1]["type"], "done")
        finally:
            manager.shutdown(timeout=2)

    def test_chat_jobs_share_one_async_runtime_and_emit_stream_chunks(self):
        import tateros_app

        manager = tateros_app.ChatJobManager()
        loop_ids = []

        async def fake_process_message(**kwargs):
            loop_ids.append(id(asyncio.get_running_loop()))
            callback = kwargs.get("response_callback")
            if callable(callback):
                callback("hel")
                callback("lo")
            return {
                "responses": ["hello"],
                "agent": True,
                "task_name": "test",
                "reasoning_content": "checked the request",
                "reasoning_summary": "Checked the request.",
                "reasoning_traces": [
                    {"role": "hermes_chat", "label": "Hermes conversation", "content": "checked the request"}
                ],
            }

        try:
            with (
                mock.patch.object(
                    tateros_app,
                    "_process_message",
                    side_effect=fake_process_message,
                ),
                mock.patch.object(tateros_app, "_save_chat_message") as save_message,
            ):
                job_ids = []
                for index in range(2):
                    created = manager.create_job(
                        user_name="User",
                        message=f"message {index}",
                        session_id="session",
                    )
                    job_id = created["job_id"]
                    job_ids.append(job_id)
                    with manager.lock:
                        future = manager.jobs[job_id]["future"]
                    future.result(timeout=3)

                with manager.lock:
                    event_types = []
                    for job_id in job_ids:
                        event_queue = manager.jobs[job_id]["events"]
                        while not event_queue.empty():
                            event_types.append(event_queue.get_nowait()["type"])

            self.assertEqual(len(set(loop_ids)), 1)
            self.assertIn("response_chunk", event_types)
            self.assertIn("done", event_types)
            self.assertTrue(
                any(
                    call.kwargs.get("reasoning_content") == "checked the request"
                    and call.kwargs.get("reasoning_summary") == "Checked the request."
                    for call in save_message.call_args_list
                )
            )
            snapshot = manager.get_snapshot(job_ids[-1]) or {}
            self.assertEqual(snapshot.get("reasoning_content"), "checked the request")
            self.assertEqual(snapshot.get("reasoning_traces", [])[0]["role"], "hermes_chat")
        finally:
            manager.shutdown(timeout=2)

    def test_chat_jobs_keep_one_shot_provider_reply_atomic(self):
        import tateros_app

        manager = tateros_app.ChatJobManager()

        async def fake_process_message(**kwargs):
            callback = kwargs.get("response_callback")
            if callable(callback):
                callback("complete response")
            return {
                "responses": ["complete response"],
                "agent": True,
                "task_name": "test",
            }

        try:
            with (
                mock.patch.object(
                    tateros_app,
                    "_process_message",
                    side_effect=fake_process_message,
                ),
                mock.patch.object(tateros_app, "_save_chat_message"),
            ):
                created = manager.create_job(
                    user_name="User",
                    message="message",
                    session_id="session",
                )
                job_id = created["job_id"]
                with manager.lock:
                    future = manager.jobs[job_id]["future"]
                future.result(timeout=3)

                with manager.lock:
                    event_queue = manager.jobs[job_id]["events"]
                    event_types = []
                    while not event_queue.empty():
                        event_types.append(event_queue.get_nowait()["type"])

            self.assertNotIn("response_chunk", event_types)
            self.assertIn("done", event_types)
        finally:
            manager.shutdown(timeout=2)


if __name__ == "__main__":
    unittest.main()
