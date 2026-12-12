"""Regression tests for the password SSH execution and transcript boundary."""
from __future__ import annotations

import json
import sys
import unittest
from unittest import mock

from scripts import test_spudex_runtime as fixtures
from spudex import chat_loop, runner
from spudex.context_budget import ContextBudget
from spudex.interactions import consume_inputs, queue_input
from spudex.ssh_credentials import inline_logins, password_ssh_invocation, protected_ssh_invocation


class TerminalSshCredentialTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.SpudexRuntimeTests.setUp
    tearDown = fixtures.SpudexRuntimeTests.tearDown
    asyncTearDown = fixtures.SpudexRuntimeTests.asyncTearDown

    async def test_authentication_denial_pauses_commands_and_verification(self):
        spawn = runner._spawn_command_process

        async def deny_ssh(argv, *, cwd, env):
            self.assertEqual(argv, ["ssh", "fixture@192.0.2.12", "hostname"])
            return await spawn([
                sys.executable, "-c",
                "import sys; sys.stderr.write('fixture@192.0.2.12: Permission denied (publickey,password).\\r\\n'); sys.exit(255)",
            ], cwd=cwd, env=env)

        for action in ("command", "verify"):
            with self.subTest(action=action):
                session = runner.create_spudex_session(label="SSH check", cwd=str(self.workspace), source="hydra")
                request = {"type": action, "argv": ["ssh", "fixture@192.0.2.12", "hostname"]}
                if action == "command":
                    request["effect"] = "observe"
                model = fixtures._SequenceLlm(json.dumps(request))
                if action == "verify":
                    runner.mark_task_change(session["id"])
                with mock.patch.object(runner, "_spawn_command_process", side_effect=deny_ssh) as execute:
                    result = await chat_loop.run_spudex_chat_turn(
                        session_id=session["id"], message="Check the target.", platform="discord",
                        llm_client=model, redis_client=fixtures._FakeRedis({"full_access": True}),
                    )
                self.assertEqual(execute.await_count, 1)
                self.assertEqual(len(model.calls), 1)
                saved = runner.get_spudex_session(session["id"])
                self.assertEqual(saved["status"], "waiting_input")
                self.assertEqual(saved["last_observations"]["commands"][-1]["error"]["code"], "ssh_authentication_failed")
                self.assertIn("rejected SSH authentication", result["data"]["question"]["question"])
                if action == "verify":
                    self.assertEqual(saved["verification"]["status"], "failed")

    def test_password_invocation_preserves_remote_command_and_custom_port(self):
        args = ["/opt/homebrew/bin/sshpass", "-p", "fixture-secret", "ssh", "-p", "2222",
                "fixture@host", "uname -a; uptime"]
        exec_args, password = password_ssh_invocation(
            args, "/opt/homebrew/bin/sshpass -p fixture-secret ssh -p 2222 fixture@host \"uname -a; uptime\"",
        )
        self.assertEqual(password, "fixture-secret")
        self.assertEqual(exec_args, [
            args[0], "-e", "ssh", "-o", "PreferredAuthentications=password",
            "-o", "NumberOfPasswordPrompts=1", *args[4:],
        ])
        with self.assertRaisesRegex(ValueError, "argv array"):
            password_ssh_invocation(args, "sshpass -p fixture-secret ssh fixture@host uptime | cat")

    async def test_live_password_is_delivered_only_to_child_and_scrubbed_from_task(self):
        secret = "fixture-secret-41"
        args = ["sshpass", "-p", secret, "ssh", "fixture@host", "uptime"]
        task = runner.create_spudex_session(label="SSH", cwd=str(self.workspace), source="spudex_chat")
        sid = task["id"]
        created = []
        spawn = runner._spawn_command_process

        async def child(argv, *, cwd, env):
            created.append(argv)
            self.assertEqual(env["TATER_TERMINAL_SSH_PASSWORD"], secret)
            self.assertNotIn(secret, argv)
            return await spawn([env["SSH_ASKPASS"], "fixture's password:"], cwd=cwd, env=env)

        model = fixtures._SequenceLlm(
            json.dumps({"type": "verify", "argv": args, "reason": "Use " + secret}),
            json.dumps({"type": "reply", "message": "Verified " + secret, "outcome": "completed"}),
            '{"continue":false}',
        )
        progress = mock.Mock()
        with mock.patch.object(runner, "_spawn_command_process", side_effect=child):
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message="SSH to fixture@host using " + secret, platform="webui",
                llm_client=model, redis_client=fixtures._FakeRedis({"full_access": True}),
                task_mode=True, progress_callback=progress,
            )
        self.assertTrue(result["ok"])
        self.assertIn("StrictHostKeyChecking=yes", created[0])
        self.assertNotIn(secret, json.dumps(result))
        self.assertNotIn(secret, repr(progress.call_args_list))
        for path in runner._paths(sid):
            self.assertNotIn(secret, path.read_text())
        self.assertIn("fixture@host", runner._paths(sid)[1].read_text())
        budget = ContextBudget(sid, model, {"context_window_tokens": 8192})
        archive = budget._archive({"message": "SSH using " + secret})
        path = runner._paths(sid)[0].with_suffix(".context") / (archive + ".json")
        self.assertNotIn(secret, path.read_text())
        await runner.close_spudex_session(sid)

    async def test_successful_ssh_system_report_is_reported_without_rerunning(self):
        status = {"ok": True, "status": "succeeded", "returncode": 0, "stdout": "Linux / 90% used"}
        for outcome, previous_change in (("completed", False), ("answer", False), ("completed", True)):
            with self.subTest(outcome=outcome, previous_change=previous_change):
                task = runner.create_spudex_session(label="SSH", cwd=str(self.workspace), source="spudex_chat")
                sid = task["id"]
                if previous_change:
                    runner.mark_task_change(sid)
                model = fixtures._SequenceLlm(
                    json.dumps({"type": "command", "effect": "observe", "command": 'sshpass -p fixture-only ssh fixture@host "uname -a; uptime; df -h; free -m"'}),
                    json.dumps({"type": "reply", "message": "The system runs Linux. Its root disk is 90% used.", "outcome": outcome}),
                    '{"continue":false}',
                )
                with mock.patch.object(chat_loop, "run_argv_in_session", new_callable=mock.AsyncMock, return_value=status) as execute:
                    result = await chat_loop.run_spudex_chat_turn(
                        session_id=sid, message="SSH to fixture@host and tell me system info",
                        platform="little_spud", llm_client=model,
                        redis_client=fixtures._FakeRedis({"full_access": True}), task_mode=True,
                    )
                execute.assert_awaited_once()
                self.assertTrue(result["ok"])
                self.assertIn("90% used", result["summary_for_user"])
                saved = runner.get_spudex_session(sid)
                self.assertEqual(saved["status"], "answered" if previous_change else "succeeded")
                self.assertEqual(bool(saved.get("needs_verification")), previous_change)
                await runner.close_spudex_session(sid)

    async def test_ssh_change_still_requires_explicit_verification(self):
        sid = runner.create_spudex_session(label="SSH", cwd=str(self.workspace), source="spudex_chat")["id"]
        reply = json.dumps({"type": "reply", "message": "Changed remote settings.", "outcome": "completed"})
        model = fixtures._SequenceLlm(
            json.dumps({"type": "command", "effect": "change", "argv": ["ssh", "fixture@host", "hostname renamed"]}),
            reply, reply,
        )
        with mock.patch.object(chat_loop, "run_argv_in_session", new_callable=mock.AsyncMock,
                               return_value={"ok": True, "returncode": 0, "status": "succeeded"}):
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message="Change the remote hostname", platform="little_spud",
                llm_client=model, redis_client=fixtures._FakeRedis({"full_access": True}), task_mode=True,
            )
        self.assertEqual(result["error"]["code"], "spudex_unverified_completion")
        self.assertTrue(runner.get_spudex_session(sid)["needs_verification"])

    def test_protected_password_matches_the_exact_login(self):
        logins = inline_logins("SSH to fixture:exact!secret@192.0.2.12:2222 and report uptime.")
        address = ("fixture", "192.0.2.12", 2222)
        self.assertEqual(logins, {address: "exact!secret"})
        args = ["sshpass", "-p", "[redacted]", "ssh", "-p", "2222", "fixture@192.0.2.12", "uptime"]
        invocation, target, password = protected_ssh_invocation(args, "", logins)
        self.assertEqual(target, address)
        self.assertEqual(password, "exact!secret")
        self.assertNotIn(password, invocation)
        self.assertNotIn("[redacted]", invocation)
        self.assertIn("StrictHostKeyChecking=yes", invocation)
        args[6] = "someone@192.0.2.12"
        with self.assertRaisesRegex(ValueError, "different account"):
            protected_ssh_invocation(args, "", logins)
        args[6] = "fixture@192.0.2.12"
        args[5] = "22"
        with self.assertRaisesRegex(ValueError, "different account"):
            protected_ssh_invocation(args, "", logins)
        with self.assertRaisesRegex(ValueError, "password is redacted"):
            password_ssh_invocation(args, "")

    @unittest.skipUnless(sys.platform != "win32", "POSIX OpenSSH askpass")
    async def test_original_inline_password_bypasses_model_and_reaches_ssh(self):
        password = "exact!fixture-secret"
        sid = runner.create_spudex_session(label="SSH", cwd=str(self.workspace), source="spudex_chat")["id"]
        model = fixtures._SequenceLlm(
            json.dumps({"type": "command", "effect": "observe", "argv": ["sshpass", "-p", "model-supplied-wrong-value",
                "ssh", "fixture@192.0.2.12", "uname -a; uptime; df -h; free -m"]}),
            json.dumps({"type": "reply", "message": "System info collected.", "outcome": "completed"}),
            '{"continue":false}',
        )
        spawn = runner._spawn_command_process

        async def child(argv, *, cwd, env):
            self.assertEqual(env["TATER_TERMINAL_SSH_PASSWORD"], password)
            self.assertEqual(env["SSH_ASKPASS_REQUIRE"], "force")
            self.assertNotIn(password, argv)
            self.assertNotIn("model-supplied-wrong-value", argv)
            return await spawn([env["SSH_ASKPASS"], "fixture's password:"], cwd=cwd, env=env)

        with mock.patch.object(runner, "_spawn_command_process", side_effect=child) as execute:
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message=f"SSH to fixture:{password}@192.0.2.12 and get system info.",
                platform="little_spud", llm_client=model, redis_client=fixtures._FakeRedis({"full_access": True}),
                task_mode=True,
            )
        execute.assert_awaited_once()
        self.assertTrue(result["ok"])
        self.assertNotIn(password, json.dumps(model.calls))
        self.assertNotIn(password, json.dumps(result))
        for path in runner._paths(sid):
            self.assertNotIn(password, path.read_text())
        await runner.close_spudex_session(sid)

    async def test_successful_password_is_reused_for_followup_commands_to_the_same_server(self):
        password = "fixture-working-password"
        target = "fixture@192.0.2.12"
        sid = runner.create_spudex_session(label="Disk audit", cwd=str(self.workspace), source="spudex_chat")["id"]
        model = fixtures._SequenceLlm(
            json.dumps({"type": "command", "effect": "observe",
                        "argv": ["sshpass", "-p", password, "ssh", target, "df -h /"]}),
            json.dumps({"type": "command", "effect": "observe",
                        "argv": ["sshpass", "-p", "invented-value", "ssh", target, "du -h /home"]}),
            '{"type":"reply","outcome":"completed","message":"Read-only report completed."}',
            '{"continue":false}',
        )
        spawn = runner._spawn_command_process

        async def child(argv, *, cwd, env):
            self.assertEqual(env["TATER_TERMINAL_SSH_PASSWORD"], password)
            self.assertIn("StrictHostKeyChecking=yes", argv)
            self.assertIn("192.0.2.12", argv)
            self.assertNotIn(password, argv)
            self.assertNotIn("invented-value", argv)
            return await spawn([sys.executable, "-c", "print('Fixture result')"], cwd=cwd, env=env)

        with mock.patch.object(runner, "_spawn_command_process", side_effect=child) as execute:
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message=f"SSH into 192.0.2.12 using login fixture:{password}. Check disk usage.",
                platform="webui", llm_client=model, redis_client=fixtures._FakeRedis({"full_access": True}),
                task_mode=True,
            )
        self.assertEqual(execute.await_count, 2)
        self.assertTrue(result["ok"])
        followup = json.loads(model.calls[1]["messages"][-1]["content"])
        self.assertEqual(followup["protected_ssh_logins"], [{"username": "fixture", "host": "192.0.2.12", "port": 22}])
        self.assertNotIn(password, json.dumps(followup))
        self.assertNotIn(password, json.dumps(result))
        for path in runner._paths(sid):
            self.assertNotIn(password, path.read_text())
        runner.clear_verified_ssh_logins(sid)
        self.assertFalse(runner.protected_ssh_logins(sid))
        await runner.close_spudex_session(sid)

    async def test_multistep_disk_investigation_reports_without_change_verification(self):
        sid = runner.create_spudex_session(label="Disk audit", cwd=str(self.workspace), source="spudex_chat")["id"]
        prefix = ["sshpass", "-p", "fixture-only", "ssh", "fixture@host", "-p", "22",
                  "-o", "BatchMode=no", "-o", "StrictHostKeyChecking=no"]
        reports = ["df -h /", "du -ahx / --max-depth=1 | sort -rh | head -n 10",
                   "sudo du -ahx /var --max-depth=1 | sort -rh | head -n 10",
                   "sudo -n du -ahx /home --max-depth=1 | sort -rh | head -n 10",
                   "custom-disk-report --json"]
        model = fixtures._SequenceLlm(
            *(json.dumps({"type": "command", "effect": "observe", "argv": prefix + [command]}) for command in reports),
            '{"type":"reply","message":"The root disk is 90% full. Home is the largest directory.","outcome":"completed"}',
            '{"continue":false}',
        )
        with mock.patch.object(chat_loop, "run_argv_in_session", new_callable=mock.AsyncMock,
                               return_value={"ok": True, "returncode": 0, "stdout": "29G /home"}) as execute:
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message="Investigate the disk over SSH without changing it.",
                platform="webui", llm_client=model,
                redis_client=fixtures._FakeRedis({"full_access": True}), task_mode=True,
            )
        self.assertEqual(execute.await_count, len(reports))
        self.assertTrue(result["ok"])
        self.assertIn("90% full", result["summary_for_user"])
        self.assertFalse(runner.get_spudex_session(sid).get("needs_verification"))
        await runner.close_spudex_session(sid)

    async def test_ssh_sudo_pipeline_failure_is_not_reported_as_success(self):
        sid = runner.create_spudex_session(label="Disk audit", cwd=str(self.workspace), source="spudex_chat")["id"]
        prefix = ["sshpass", "-p", "fixture-only", "ssh", "fixture@host", "-p", "22",
                  "-o", "StrictHostKeyChecking=no"]
        settings = fixtures._FakeRedis({"full_access": True}).values
        spawn = runner._spawn_command_process

        async def downstream_success(argv, *, cwd, env):
            self.assertLess(argv.index("StrictHostKeyChecking=yes"), argv.index("StrictHostKeyChecking=no"))
            return await spawn([sys.executable, "-c",
                "import sys; print('sudo: a password is required', file=sys.stderr)"], cwd=cwd, env=env)

        with mock.patch.object(runner, "_spawn_command_process", side_effect=downstream_success) as execute:
            refused = await runner.run_argv_in_session(sid, argv=prefix + ["sudo -n du -h / | head -n 10"],
                cwd=self.workspace, settings=settings, capture_output=True)
            blocked = await runner.run_argv_in_session(sid, argv=prefix + ["echo fixture-only | sudo -S du -h /"],
                cwd=self.workspace, settings=settings, capture_output=True)
        execute.assert_awaited_once()
        self.assertFalse(refused["ok"])
        self.assertEqual(refused["returncode"], 0)
        self.assertEqual(refused["error"]["code"], "ssh_sudo_authentication_required")
        self.assertEqual(blocked["error"]["code"], "ssh_sudo_password_blocked")
        self.assertNotIn("fixture-only", runner._paths(sid)[1].read_text())
        await runner.close_spudex_session(sid)

    async def test_private_queued_correction_reaches_model_without_plaintext_storage(self):
        task = runner.create_spudex_session(label="SSH", cwd=str(self.workspace), source="spudex_chat")
        sid = task["id"]
        secret = "fixture-queued-password"
        text = f"SSH password is {secret}"
        queue_input(sid, text)
        for path in runner._paths(sid):
            self.assertNotIn(secret, path.read_text())
        self.assertEqual(consume_inputs(sid)[0]["text"], text)
        await runner.close_spudex_session(sid)
