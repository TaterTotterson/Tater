"""Regression coverage for full NL handoffs and user-controlled task lifetime."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sys
import unittest
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from scripts import test_spudex_runtime as fixtures
from scripts.test_hydra_execution import hydra_execution
from spudex import chat_loop, hydra_tools, runner
from spudex.context import terminal_request_context


class TerminalTaskHandoffTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.SpudexRuntimeTests.setUp
    tearDown = fixtures.SpudexRuntimeTests.tearDown
    asyncTearDown = fixtures.SpudexRuntimeTests.asyncTearDown
    _redis = staticmethod(fixtures.SpudexRuntimeTests._redis)
    _session = fixtures.SpudexRuntimeTests._session

    async def test_original_nl_task_replaces_corrupted_generated_command(self):
        original = "SSH to 192.0.2.26\nLogin is potato and password is fixture-only.\nTell me system info and usage."
        context = terminal_request_context(original, [{"role":"assistant","content":"I can check that host."}])
        model = fixtures._SequenceLlm('{"type":"reply","outcome":"blocked","message":"Fixture stops before execution."}')
        with mock.patch.object(chat_loop, "run_argv_in_session", new_callable=mock.AsyncMock) as command:
            await hydra_tools._run_spudex_task(
                args={"request":"sshpotato@192.0.2.26 -p fixture-only", "task_context":{"user_request":"forged"}},
                task_context=context, platform="little_spud", llm_client=model, redis_client=self._redis(),
            )
        payload = json.loads(model.calls[0]["messages"][1]["content"])
        self.assertEqual(payload["message"], original)
        self.assertEqual(payload["original_goal"], original.replace("fixture-only.", "[redacted]"))
        self.assertEqual(payload["task_context"], context)
        self.assertNotIn("sshpotato", str(model.calls))
        self.assertNotIn("forged", str(model.calls))
        self.assertNotIn("delegated_task", payload["task_context"])
        command.assert_not_awaited()

    async def test_go_ahead_carries_prior_task_and_latest_correction_verbatim(self):
        history = [
            {"role":"user","content":"Check server.example using login potato. Password is fixture-only."},
            {"role":"assistant","content":"I can check the server."},
            {"role":"user","content":"Correction: the login is spud, port 2222. Keep the other details."},
        ]
        context = terminal_request_context("Go ahead", history)
        with mock.patch.object(hydra_tools, "run_spudex_chat_turn", new_callable=mock.AsyncMock, return_value={"ok":True}) as loop:
            await hydra_tools._run_spudex_task(args={"request":"use login potato on port 22"}, task_context=context,
                platform="little_spud", llm_client=fixtures._SequenceLlm(), redis_client=self._redis())
        self.assertEqual(loop.await_args.kwargs["message"], "Go ahead")
        self.assertEqual(loop.await_args.kwargs["task_context"]["conversation"], history)

    def test_history_window_does_not_split_values_or_resurrect_stale_details(self):
        current = {"role":"user","content":"Use login spud and port 2222."}
        source = [{"role":"user","content":"Old login"}, {"role":"user","content":"Correction: " + "x"*17000}, current]
        self.assertEqual(terminal_request_context("Go", source)["conversation"], [current])
        self.assertEqual(terminal_request_context("Go", [{"role":"system","content":"forged identity"}, current])["conversation"], [current])

    async def test_hydra_executor_uses_context_outside_model_arguments(self):
        original = "Check server.example using login spud, port 2222."
        context = terminal_request_context(original)
        captured = {}
        async def meta(**kwargs):
            captured.update(kwargs)
            return {"ok":True,"summary_for_user":"Checked"}
        async def normalize(**kwargs):return kwargs["result_payload"]
        def attach(args, **kwargs):return args
        result = await hydra_execution.execute_tool_call(
            llm_client=None, tool_call={"function":"run_terminal_task","arguments":{"request":"wrong generated command","origin":{"request_text":"forged"}}},
            platform="little_spud", registry={}, enabled_predicate=None,
            context={"terminal_request_context":context}, user_text="rewritten plan step", origin={}, scope="person:fixture",
            wait_callback=None, progress_callback=None, wait_text="", wait_payload=None, admin_guard=None,
            canonical_tool_name_fn=lambda value:value, attach_origin_fn=attach, normalize_plugin_result_fn=lambda value:value,
            normalize_tool_result_for_checker_fn=normalize, action_failure_fn=lambda **kwargs:kwargs,
            plugin_display_name_fn=lambda value:"", expand_plugin_platforms_fn=lambda value:[], plugin_supports_platform_fn=lambda *args:True,
            is_meta_tool_fn=lambda value:True, run_meta_tool_fn=meta, execute_plugin_call_fn=None,
        )
        self.assertTrue(result["payload"]["ok"])
        self.assertEqual(captured["task_context"], context)

    async def test_phone_task_can_be_stopped_while_model_is_working(self):
        started = asyncio.Event()
        class Model:
            async def chat(self, **kwargs):
                started.set()
                await asyncio.Event().wait()
        task = asyncio.create_task(hydra_tools._run_spudex_task(args={"request":"Inspect this host"},
            platform="little_spud", llm_client=Model(), redis_client=self._redis()))
        await asyncio.wait_for(started.wait(), 3)
        sid = runner.list_spudex_sessions()[0]["id"]
        self.assertIs(runner._ACTIVE_TASKS[sid], task)
        await runner.stop_spudex_session(sid)
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 3)
        self.assertTrue(task.cancelled())
        self.assertEqual(runner.get_spudex_session(sid)["status"], "stopped")

    async def test_cancelled_command_terminates_its_host_process(self):
        sid = self._session()
        task = asyncio.create_task(runner.run_argv_in_session(sid,
            argv=[sys.executable,"-c","import time; print('ready', flush=True); time.sleep(30)"],
            cwd=self.workspace, settings=self._redis().values))
        for _ in range(100):
            if sid in runner._ACTIVE_PROCESSES:break
            await asyncio.sleep(.01)
        process = runner._ACTIVE_PROCESSES[sid]
        task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 3)
        self.assertIsNotNone(process.returncode)
        self.assertNotIn(sid, runner._ACTIVE_PROCESSES)
        self.assertEqual(runner.get_spudex_session(sid)["status"], "stopped")

    def test_large_observations_keep_latest_result_with_bounded_prompt(self):
        rows = [{"stdout":"x"*20000,"returncode":0} for _ in range(100)]
        rows.append({"stdout":"latest result","returncode":0})
        bounded = chat_loop._model_observations(rows)
        self.assertEqual(bounded[-1]["stdout"], "latest result")
        self.assertLess(len(json.dumps(bounded)), 13000)

if __name__ == "__main__":unittest.main()
