"""Exercise task ownership, interactive tools, file changes and verified completion."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys
import unittest
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:sys.path.insert(0,str(REPO))
from scripts import test_spudex_runtime as fixtures
from spudex import chat_loop, runner, terminal, jobs, files, workspace, hydra_tools, task_state
from spudex.completion import completion_blocker
from spudex.context import terminal_request_context


class TerminalAgentToolsTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.SpudexRuntimeTests.setUp
    tearDown = fixtures.SpudexRuntimeTests.tearDown
    asyncTearDown = fixtures.SpudexRuntimeTests.asyncTearDown
    _redis = staticmethod(fixtures.SpudexRuntimeTests._redis)
    _session = fixtures.SpudexRuntimeTests._session

    async def wait_for(self, predicate):
        for _ in range(200):
            value=predicate()
            if value:return value
            await asyncio.sleep(.01)
        self.fail('Timed out waiting for fixture state')

    async def test_stop_during_command_cancels_controller_and_prevents_next_command(self):
        sid=self._session();marker=self.workspace/'must-not-run'
        model=fixtures._SequenceLlm(
            json.dumps({'type':'command','argv':[sys.executable,'-c','import time; time.sleep(30)']}),
            json.dumps({'type':'command','argv':[sys.executable,'-c',f'from pathlib import Path; Path({str(marker)!r}).touch()']}),
        )
        task=asyncio.create_task(chat_loop.run_spudex_chat_turn(session_id=sid,message='Fixture task',platform='webui',llm_client=model,redis_client=self._redis()))
        runner.register_spudex_task(sid,task)
        await self.wait_for(lambda:sid in runner._ACTIVE_PROCESSES)
        await runner.stop_spudex_session(sid)
        self.assertTrue(task.cancelled());self.assertFalse(marker.exists())
        self.assertEqual(len(model.calls),1)
        self.assertEqual(runner.get_spudex_session(sid)['status'],'stopped')

    async def test_background_jobs_keep_identity_and_outputs_across_foreground_commands(self):
        sid=self._session();settings=self._redis().values
        controller=asyncio.create_task(asyncio.Event().wait());runner.register_spudex_task(sid,controller)
        ids=[]
        for label in ['FIRST','SECOND']:
            result=await runner.run_argv_in_session(sid,argv=[sys.executable,'-c',f'import time; print({label!r},flush=True); time.sleep(30)'],cwd=self.workspace,settings=settings,background=True)
            ids.append(result['job_id'])
        self.assertNotEqual(*ids)
        result=await runner.run_argv_in_session(sid,argv=[sys.executable,'-c','print("foreground")'],cwd=self.workspace,settings=settings,capture_output=True)
        self.assertEqual(result['stdout'].strip(),'foreground')
        self.assertIs(runner._ACTIVE_TASKS[sid],controller)
        for job_id,label in zip(ids,['FIRST','SECOND']):
            await self.wait_for(lambda:label in ''.join(row['text'] for row in runner.read_spudex_logs(job_id)['entries']))
            self.assertIn(job_id,runner._ACTIVE_PROCESSES)
            self.assertEqual(runner.get_spudex_session(job_id)['parent_session_id'],sid)
        await runner.stop_spudex_session(sid)
        self.assertTrue(controller.cancelled())
        self.assertTrue(all(job_id not in runner._ACTIVE_PROCESSES for job_id in ids))
        self.assertTrue(all(runner.get_spudex_session(job_id)['status']=='stopped' for job_id in ids))

    async def test_jobs_are_owned_and_log_polling_has_independent_cursors(self):
        sid=self._session();other=self._session('other');child=runner.create_spudex_session(label='job')
        job_id=child['id'];runner.update_spudex_session(job_id,parent_session_id=sid,status='succeeded',returncode=0)
        runner.append_session_log(job_id,stream='stdout',text='one')
        result=await jobs.poll_job(sid,job_id,wait_ms=0)
        self.assertEqual([row['text'] for row in result['entries']],['one'])
        self.assertFalse((await jobs.poll_job(sid,job_id,wait_ms=0))['entries'])
        runner.append_session_log(job_id,stream='stdout',text='two')
        self.assertEqual((await jobs.poll_job(sid,job_id,wait_ms=0))['entries'][0]['text'],'two')
        with self.assertRaises(ValueError):await jobs.execute_job_action(other,{'type':'job_stop','job_id':job_id},redis_client=self._redis())
        self.assertEqual(runner.get_spudex_session(job_id)['status'],'succeeded')

    @unittest.skipUnless(os.name=='posix' and hasattr(os,'posix_spawn'),'POSIX terminals')
    async def test_agent_interactive_terminal_preserves_directory_environment_and_input(self):
        sid=self._session();redis=self._redis();sub=self.workspace/'sub';sub.mkdir()
        runner.update_spudex_session(sid,project=workspace.project_row(self.workspace))
        with mock.patch.dict(os.environ,{'SHELL':'/bin/sh','PS1':'fixture$ '}):
            result=await jobs.execute_job_action(sid,{'type':'terminal_start'},redis_client=redis)
        job_id=result['job_id']
        async def until(needle):
            return await self.wait_for(lambda:needle in ''.join(row['text'] for row in runner.read_spudex_logs(job_id)['entries']))
        await jobs.execute_job_action(sid,{'type':'terminal_input','job_id':job_id,'data':'cd sub; export TATER_FIXTURE_VALUE=potato\n'},redis_client=redis)
        await jobs.execute_job_action(sid,{'type':'terminal_input','job_id':job_id,'data':'printf "VALUE=%s DIR=%s\\n" "$TATER_FIXTURE_VALUE" "$PWD"\n'},redis_client=redis)
        await until(f'VALUE=potato DIR={sub.resolve()}')
        await jobs.execute_job_action(sid,{'type':'terminal_input','job_id':job_id,'data':'read answer; printf "ANSWER=%s\\n" "$answer"\n'},redis_client=redis)
        await jobs.execute_job_action(sid,{'type':'terminal_input','job_id':job_id,'data':'spud\n'},redis_client=redis)
        await until('ANSWER=spud')
        await runner.stop_spudex_session(sid)
        self.assertNotIn(job_id,terminal._TERMINALS)

    def test_file_pages_and_exact_edits_preserve_unrelated_content(self):
        sid=self._session();target=self.workspace/'many.txt';target.write_text(''.join(f'line {i}\n' for i in range(1,501)))
        project=workspace.project_row(self.workspace)
        page=workspace.inspect_project(project,'read_file',path='many.txt',start_line=201,line_count=3)
        self.assertEqual(page['content'],'line 201\nline 202\nline 203\n');self.assertEqual(page['next_line'],204)
        result=files.edit_file(sid,path='many.txt',cwd=self.workspace,old_text='line 202\n',new_text='changed\n',expected_sha256=page['sha256'])
        self.assertTrue(result['ok']);self.assertIn('line 201\nchanged\nline 203\n',target.read_text())
        self.assertTrue(target.read_text().endswith('line 500\n'))
        with self.assertRaises(ValueError):files.edit_file(sid,path='many.txt',cwd=self.workspace,old_text='line ',new_text='x')
        with self.assertRaises(ValueError):files.edit_file(sid,path='many.txt',cwd=self.workspace,old_text='changed',new_text='oops',expected_sha256=page['sha256'])

    def test_pending_exact_edit_does_not_overwrite_a_later_user_change(self):
        sid=self._session();target=self.workspace/'pending.txt';target.write_text('before\n')
        result=files.edit_file(sid,path='pending.txt',cwd=self.workspace,old_text='before',new_text='after',require_approval=True)
        self.assertTrue(result['pending']);target.write_text('user edit\n')
        approved=runner.approve_spudex_file_change(sid,result['change']['id'])
        self.assertFalse(approved['ok']);self.assertEqual(approved['error']['code'],'file_changed')
        self.assertEqual(target.read_text(),'user edit\n')

    def test_text_patch_edits_adds_deletes_and_records_review(self):
        sid=self._session();(self.workspace/'one.txt').write_text('before\n');(self.workspace/'gone.txt').write_text('delete\n')
        patch='''diff --git a/one.txt b/one.txt
--- a/one.txt
+++ b/one.txt
@@ -1 +1 @@
-before
+after
diff --git a/new.txt b/new.txt
new file mode 100644
--- /dev/null
+++ b/new.txt
@@ -0,0 +1 @@
+created
diff --git a/gone.txt b/gone.txt
deleted file mode 100644
--- a/gone.txt
+++ /dev/null
@@ -1 +0,0 @@
-delete
'''
        result=files.apply_patch(sid,patch=patch,project=workspace.project_row(self.workspace),full_access=True)
        self.assertTrue(result['ok']);self.assertEqual((self.workspace/'one.txt').read_text(),'after\n')
        self.assertEqual((self.workspace/'new.txt').read_text(),'created\n');self.assertFalse((self.workspace/'gone.txt').exists())
        self.assertEqual(len(runner.get_spudex_session(sid)['file_changes']),3)
        self.assertTrue(runner.get_spudex_session(sid)['needs_verification'])

    def test_invalid_multifile_patch_makes_no_partial_changes(self):
        sid=self._session();one=self.workspace/'one.txt';two=self.workspace/'two.txt';one.write_text('first\n');two.write_text('second\n')
        patch='--- a/one.txt\n+++ b/one.txt\n@@ -1 +1 @@\n-first\n+changed\n--- a/two.txt\n+++ b/two.txt\n@@ -1 +1 @@\n-wrong preimage\n+changed\n'
        with self.assertRaises(ValueError):files.apply_patch(sid,patch=patch,project=workspace.project_row(self.workspace),full_access=True)
        self.assertEqual(one.read_text(),'first\n');self.assertEqual(two.read_text(),'second\n')
        with self.assertRaises(PermissionError):files.apply_patch(sid,patch=patch,project=workspace.project_row(self.workspace),full_access=False)

    async def test_failed_verification_cannot_be_overridden_by_a_completion_reply(self):
        sid=self._session();model=fixtures._SequenceLlm(
            json.dumps({'type':'verify','argv':[sys.executable,'-c','raise SystemExit(1)']}),
            json.dumps({'type':'reply','outcome':'completed','message':'Done.'}),
            json.dumps({'type':'reply','outcome':'completed','message':'Done.'}),
        )
        result=await chat_loop.run_spudex_chat_turn(session_id=sid,message='Check and complete the fixture',platform='webui',llm_client=model,redis_client=self._redis())
        self.assertFalse(result['ok']);self.assertEqual(result['error']['code'],'spudex_unverified_completion')
        self.assertEqual(runner.get_spudex_session(sid)['verification']['status'],'failed')

    async def test_verified_result_wins_after_an_early_failure_and_a_noop_retry(self):
        sid = self._session()
        path = self.workspace / "ready.txt"
        set_state = [
            sys.executable, "-c",
            f"from pathlib import Path\np = Path({str(path)!r})\n"
            "if p.exists():\n    raise SystemExit(1)\np.write_text('ready')",
        ]
        check_state = [
            sys.executable, "-c",
            f"from pathlib import Path; raise SystemExit(Path({str(path)!r}).read_text() != 'ready')",
        ]
        early_failure = [sys.executable, "-c", "import sys; sys.exit('Permission denied')"]
        incorrect_reply = {"type": "reply", "outcome": "failed", "message": "The latest attempt failed with Permission denied."}
        model = fixtures._SequenceLlm(*(json.dumps(action) for action in (
            {"type": "command", "effect": "change", "argv": early_failure},
            {"type": "command", "effect": "change", "argv": set_state},
            {"type": "command", "effect": "change", "argv": set_state},
            incorrect_reply,
            {"type": "verify", "argv": check_state},
            incorrect_reply,
        )))
        result = await chat_loop.run_spudex_chat_turn(
            session_id=sid, message="Set the fixture state to ready.", platform="discord",
            llm_client=model, redis_client=self._redis(context_window_tokens=32768), task_mode=True,
        )

        self.assertTrue(result["ok"])
        self.assertIn("confirmed", result["summary_for_user"])
        self.assertNotIn("Permission denied", result["summary_for_user"])
        attempts = result["data"]["commands"]
        self.assertEqual([row["attempt"] for row in attempts], [1, 2, 3, 4])
        self.assertEqual([row["returncode"] for row in attempts], [1, 0, 1, 0])
        self.assertIn("Permission denied", attempts[0]["stderr"])
        self.assertEqual(attempts[2]["stderr"], "")
        self.assertIn("not been verified", json.loads(model.calls[4]["messages"][-1]["content"])["loop_notes"][-1])

    async def test_local_verification_cannot_clear_pending_remote_verification(self):
        sid = self._session()
        endpoint = "ssh://192.0.2.12:2222"
        completed = {"type": "reply", "outcome": "completed", "message": "Done."}
        model = fixtures._SequenceLlm(*(json.dumps(action) for action in (
            {"type": "command", "effect": "change", "argv": ["ssh", "-p", "2222", "fixture@192.0.2.12", "fixture-change"]},
            {"type": "verify", "argv": ["fixture-check-local"]},
            completed,
            completed,
        )))
        with mock.patch.object(chat_loop, "run_argv_in_session", new_callable=mock.AsyncMock,
                               return_value={"ok": True, "status": "succeeded", "returncode": 0}):
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message="Change a fixture on the remote host.", platform="discord",
                llm_client=model, redis_client=self._redis(context_window_tokens=32768), task_mode=True,
            )

        self.assertFalse(result["ok"])
        self.assertEqual(result["error"]["code"], "spudex_unverified_completion")
        self.assertIn(endpoint, result["error"]["message"])
        self.assertEqual(runner.get_spudex_session(sid)["verification_destinations"], [endpoint])

    async def test_unverified_outcome_reports_latest_observed_failure(self):
        sid = self._session()
        model = fixtures._SequenceLlm(*(json.dumps(action) for action in (
            {"type": "command", "effect": "change", "argv": ["fixture-change"]},
            {"type": "verify", "argv": ["fixture-check"]},
            {"type": "reply", "outcome": "failed", "message": "The verification got Permission denied."},
        )))
        observations = [
            {"ok": False, "status": "failed", "returncode": 1, "stderr": "Permission denied"},
            {"ok": False, "status": "failed", "returncode": 3, "stderr": ""},
        ]
        with mock.patch.object(chat_loop, "run_argv_in_session", new_callable=mock.AsyncMock, side_effect=observations):
            result = await chat_loop.run_spudex_chat_turn(
                session_id=sid, message="Change the fixture and check it.", platform="discord",
                llm_client=model, redis_client=self._redis(context_window_tokens=32768), task_mode=True,
            )

        self.assertFalse(result["ok"])
        message = result["error"]["message"]
        self.assertIn("Verification exited with code 3", message)
        self.assertIn("still unverified", message)
        self.assertNotIn("Permission denied", message)

    def test_each_pending_target_requires_matching_verification(self):
        sid = self._session()
        destinations = ["ssh://192.0.2.12:2222", "ssh://192.0.2.13:22"]
        runner.mark_task_change(sid)
        for destination in destinations:
            runner.require_target_verification(sid, destination)
        runner.set_spudex_verification(sid, status="passed", destination=destinations[1])
        self.assertEqual(runner.get_spudex_session(sid)["verification_destinations"], destinations[:1])
        self.assertTrue(completion_blocker(sid))
        runner.set_spudex_verification(sid, status="passed", destination=destinations[0])
        self.assertFalse(completion_blocker(sid))

    def test_new_work_invalidates_an_earlier_successful_verification(self):
        sid=self._session();runner.mark_task_change(sid)
        runner.set_spudex_verification(sid,command='fixture check',status='passed')
        self.assertFalse(completion_blocker(sid))
        runner.write_spudex_file_in_session(sid,path='result.txt',content='new work',cwd=self.workspace)
        self.assertIn('not been verified',completion_blocker(sid))

    async def test_phone_binding_reuses_observations_and_keeps_identities_separate(self):
        origin={'person_id':'person:one','scope':'conversation:one','device_id':'phone-one'}
        key=task_state.conversation_key('little_spud',origin)
        async def turn(text,key):
            model=fixtures._SequenceLlm(json.dumps({'type':'reply','outcome':'answer','message':'Fixture response.','memory_summary':'Remember the remote session.'}),json.dumps({'continue':False}))
            result=await hydra_tools._run_spudex_task(args={'request':'generated rewrite'},conversation_binding=key,
                task_context=terminal_request_context(text),platform='little_spud',llm_client=model,redis_client=self._redis(default_cwd=str(self.workspace)))
            return result['data']['session_id'],model
        sid,_=await turn('First full task',key)
        runner.append_session_log(sid,stream='stdout',text='Observed remote result, not a guessed chat summary.')
        followup,model=await turn('Use the same remote result',key)
        self.assertEqual(sid,followup);self.assertEqual(runner.get_spudex_session(sid)['goal'],'First full task')
        payload=json.loads(model.calls[0]['messages'][1]['content'])
        self.assertIn('Observed remote result',str(payload['session_context']))
        self.assertEqual(payload['memory_summary'],'Remember the remote session.')
        other,_=await turn('Independent user',task_state.conversation_key('little_spud',{**origin,'person_id':'person:two'}))
        self.assertNotEqual(sid,other)
        fresh,_=workspace.prepare_task(message="Start another task", default_cwd=str(self.workspace))
        self.assertNotEqual(sid,fresh["id"])

    async def test_discord_followup_retains_evidence_even_if_router_requests_a_reset(self):
        origin = {"user_id": "member-one", "channel_id": "channel-one"}
        settings = self._redis(default_cwd=str(self.workspace))
        with mock.patch.object(hydra_tools, "spudex_enabled_for_platform", return_value=True):
            first_model = fixtures._SequenceLlm(
                '{"type":"reply","outcome":"answer","message":"Initial result."}', '{"continue":false}',
            )
            first = await hydra_tools.run_spudex_hydra_tool(
                tool_id="run_terminal_task", args={"request": "Inspect environment"},
                platform="discord", origin=origin, llm_client=first_model, redis_client=settings,
            )
            session_id = first["data"]["session_id"]
            runner.append_session_log(session_id, stream="stdout", text="Observed fixture result on the target.")
            followup_model = fixtures._SequenceLlm(
                '{"type":"reply","outcome":"answer","message":"Used the initial result."}', '{"continue":false}',
            )
            followup = await hydra_tools.run_spudex_hydra_tool(
                tool_id="run_terminal_task", args={"request": "Use those results", "new_task": True},
                platform="discord", origin=origin, llm_client=followup_model, redis_client=settings,
                task_context=terminal_request_context("Use the latest inspection to explain the finding."),
            )
        self.assertEqual(followup["data"]["session_id"], session_id)
        payload = json.loads(followup_model.calls[0]["messages"][1]["content"])
        self.assertIn("Observed fixture result on the target.", str(payload["session_context"]))
        self.assertEqual(payload["task_context"]["user_request"], "Use the latest inspection to explain the finding.")

    @unittest.skipUnless(os.name=='posix' and hasattr(os,'posix_spawn'),'POSIX terminals')
    async def test_agent_edits_file_uses_interactive_job_and_verifies_real_output(self):
        sid=self._session();(self.workspace/'story.txt').write_text('before\n')
        runner.update_spudex_session(sid,project=workspace.project_row(self.workspace))
        class Model:
            stage=0
            async def chat(model,**kwargs):
                prompt = kwargs["messages"][0]["content"]
                if 'strict continuation judge' in prompt:
                    return {'message':{'content':'{"continue":false}'}}
                if prompt.startswith("Summarize observed terminal results"):
                    return {"message": {"content": "The file edit ran. Check the owned shell's exit status."}}
                model.stage+=1
                payload=json.loads(kwargs['messages'][-1]['content'])
                if model.stage==1:action={'type':'read_file','path':'story.txt'}
                elif model.stage==2:action={'type':'edit_file','path':'story.txt','old_text':'before\n','new_text':'after\n','expected_sha256':payload['commands_this_turn'][-1]['result']['sha256']}
                elif model.stage==3:action={'type':'terminal_start'}
                elif model.stage==4:action={'type':'terminal_input','job_id':payload['jobs'][0]['id'],'data':'cat story.txt; exit\n','wait_ms':500}
                elif model.stage==5:action={'type':'job_poll','job_id':payload['jobs'][0]['id'],'wait_ms':500}
                elif model.stage==6:
                    job = payload["jobs"][0]
                    if job["status"] in {"queued", "running"}:
                        model.stage = 5
                        action = {"type": "job_poll", "job_id": job["id"], "wait_ms": 500}
                    else:
                        action = {"type": "verify", "job_id": job["id"]}
                else:action={'type':'reply','outcome':'completed','message':'Updated and checked the file.'}
                return fixtures._native_response(action)
        with mock.patch.dict(os.environ,{'SHELL':'/bin/sh','PS1':'fixture$ '}):
            result=await chat_loop.run_spudex_chat_turn(session_id=sid,message='Change before to after and check it in the terminal',platform='webui',llm_client=Model(),redis_client=self._redis())
        self.assertTrue(result['ok']);self.assertEqual((self.workspace/'story.txt').read_text(),'after\n')
        saved=runner.get_spudex_session(sid)
        self.assertEqual(saved['verification']['status'],'passed')
        self.assertEqual(saved['verification']['revision'],saved['work_revision'])
        self.assertTrue(saved['last_observations']['commands'])
        child=runner.child_sessions(sid)[0]
        self.assertIn('after',''.join(row['text'] for row in runner.read_spudex_logs(child['id'])['entries']))

    async def test_background_logs_keep_new_output_after_the_capture_limit(self):
        sid=self._session()
        result=await runner.run_argv_in_session(sid,argv=[sys.executable,'-c','print("x"*100000); print("LATEST_MARKER",flush=True)'],cwd=self.workspace,settings=self._redis(max_output_bytes=16384).values,background=True)
        job_id=result['job_id']
        await self.wait_for(lambda:job_id not in runner._ACTIVE_PROCESSES)
        output=''.join(row['text'] for row in runner.read_spudex_logs(job_id,tail=True,limit=1000)['entries'])
        self.assertIn('LATEST_MARKER',output)

    def test_interrupted_jobs_are_not_reported_as_running_after_runtime_loss(self):
        sid=self._session();child=runner.create_spudex_session(label='interrupted fixture')
        runner.update_spudex_session(child['id'],parent_session_id=sid,status='running')
        self.assertEqual(jobs.list_jobs(sid)[0]['status'],'interrupted')

    async def test_explaining_a_failed_task_does_not_claim_it_is_complete(self):
        sid=self._session();runner.set_spudex_verification(sid,command='previous check',status='failed')
        model=fixtures._SequenceLlm(json.dumps({'type':'reply','outcome':'answer','message':'The previous verification failed.'}),json.dumps({'continue':False}))
        result=await chat_loop.run_spudex_chat_turn(session_id=sid,message='Why did the previous check fail?',platform='webui',llm_client=model,redis_client=self._redis())
        self.assertTrue(result['ok']);self.assertEqual(runner.get_spudex_session(sid)['status'],'answered')
        self.assertEqual(runner.get_spudex_session(sid)['verification']['status'],'failed')

    def test_patch_commit_rolls_back_earlier_files_on_a_write_failure(self):
        sid=self._session();one=self.workspace/'one.txt';two=self.workspace/'two.txt';one.write_text('first\n');two.write_text('second\n')
        patch='--- a/one.txt\n+++ b/one.txt\n@@ -1 +1 @@\n-first\n+changed\n--- a/two.txt\n+++ b/two.txt\n@@ -1 +1 @@\n-second\n+changed\n'
        original=files.atomic_write;calls=0
        def write(*args,**kwargs):
            nonlocal calls
            calls+=1
            if calls==2:raise OSError('fixture disk error')
            return original(*args,**kwargs)
        with mock.patch.object(files,'atomic_write',side_effect=write):
            with self.assertRaises(OSError):files.apply_patch(sid,patch=patch,project=workspace.project_row(self.workspace),full_access=True)
        self.assertEqual(one.read_text(),'first\n');self.assertEqual(two.read_text(),'second\n')
        self.assertFalse(runner.get_spudex_session(sid).get('file_changes'))

    @unittest.skipUnless(sys.platform=='darwin','macOS posix_spawn cleanup')
    async def test_cancelled_process_setup_reaps_the_unpublished_child(self):
        launched=[];spawn=os.posix_spawn
        def capture(*args,**kwargs):
            pid=spawn(*args,**kwargs);launched.append(pid);return pid
        async def cancelled(fd):
            os.close(fd)
            raise asyncio.CancelledError()
        with mock.patch.object(os,'posix_spawn',side_effect=capture),mock.patch.object(runner,'_stream_reader_for_fd',side_effect=cancelled):
            with self.assertRaises(asyncio.CancelledError):
                await runner._spawn_macos_process([sys.executable,'-c','import time; time.sleep(30)'],cwd=self.workspace,env=runner._subprocess_env(full_access=True))
        self.assertEqual(len(launched),1)
        with self.assertRaises(ProcessLookupError):os.kill(launched[0],0)

    async def test_concurrent_phone_requests_cannot_share_an_active_controller(self):
        started=asyncio.Event()
        class Model:
            async def chat(self,**kwargs):started.set();await asyncio.Event().wait()
        key='fixture-conversation-key'
        task=asyncio.create_task(hydra_tools._run_spudex_task(args={'request':'first task'},conversation_binding=key,platform='little_spud',llm_client=Model(),redis_client=self._redis(default_cwd=str(self.workspace))))
        await asyncio.wait_for(started.wait(),3)
        result=await hydra_tools._run_spudex_task(args={'request':'second task'},conversation_binding=key,platform='little_spud',llm_client=Model(),redis_client=self._redis(default_cwd=str(self.workspace)))
        self.assertTrue(result['ok']);self.assertTrue(result['data']['queued'])
        sid=runner.list_spudex_sessions()[0]['id']
        self.assertEqual(runner.get_spudex_session(sid)['pending_inputs'][0]['text'],'second task')
        await runner.stop_spudex_session(sid)
        self.assertTrue(task.cancelled())

    async def test_closing_a_task_stops_and_removes_owned_jobs(self):
        sid=self._session()
        result=await runner.run_argv_in_session(sid,argv=[sys.executable,'-c','import time; time.sleep(30)'],cwd=self.workspace,settings=self._redis().values,background=True)
        job_id=result['job_id'];process=runner._ACTIVE_PROCESSES[job_id]
        await runner.close_spudex_session(sid)
        self.assertFalse(runner.get_spudex_session(sid));self.assertFalse(runner.get_spudex_session(job_id))
        self.assertIsNotNone(process.returncode);self.assertNotIn(job_id,runner._ACTIVE_PROCESSES)

    def test_a_phone_followup_does_not_resume_a_task_being_closed(self):
        first=task_state.prepare_bound_task(key='fixture-key',goal='First task',cwd=str(self.workspace),platform='little_spud',source='hydra')
        runner.update_spudex_session(first['id'],closing=True,stop_requested=True)
        second=task_state.prepare_bound_task(key='fixture-key',goal='Follow-up',cwd=str(self.workspace),platform='little_spud',source='hydra')
        self.assertNotEqual(first['id'],second['id'])

if __name__=='__main__':unittest.main()
