"""Contracts for native tools, context compaction, questions and live steering."""
from __future__ import annotations
import asyncio
import json
import unittest
from unittest import mock

from scripts import test_spudex_runtime as fixtures
_FakeRedis = fixtures._FakeRedis
_SequenceLlm = fixtures._SequenceLlm
from spudex import runner, chat_loop
from spudex.model_tools import ToolClient, InvalidToolCall, catalog, validate
from spudex.context_budget import ContextBudget, read_archive
from spudex.interactions import queue_input
from spudex.stall_guard import StallGuard, StalledTask


class ModelLoopTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.SpudexRuntimeTests.setUp
    tearDown = fixtures.SpudexRuntimeTests.tearDown
    asyncTearDown = fixtures.SpudexRuntimeTests.asyncTearDown

    def task(self):
        return runner.create_spudex_session(label='Fixture',goal='Original task',cwd=str(self.workspace),source='spudex_chat')['id']

    def redis(self, **settings):
        return _FakeRedis({'enabled':True,'full_access':True,'default_cwd':str(self.workspace),**settings})

    async def turn(self, sid, model, message='Original task', **kwargs):
        return await chat_loop.run_spudex_chat_turn(session_id=sid,message=message,platform='webui',llm_client=model,redis_client=self.redis(),**kwargs)

    async def test_native_schema_validates_function_and_arguments_before_execution(self):
        class Model:
            async def chat(self, **kwargs):
                return {'message':{'tool_calls':[{'function':{'name':'reply','arguments':json.dumps({'message':'Hello','outcome':'answer'})}}]}}
        client=ToolClient(Model(),mode='build',full_access=True)
        response=await client.chat(messages=[{'role':'system','content':'rules'}])
        self.assertEqual(response['_terminal_action']['type'],'reply')
        class Spoof:
            async def chat(self,**kwargs):
                return {'message':{'tool_calls':[{'function':{'name':'reply','arguments':{'type':'command','command':'touch unsafe'}}}]}}
        with self.assertRaises(InvalidToolCall):
            await ToolClient(Spoof(),mode='build',full_access=True).chat(messages=[{'role':'system','content':'rules'}])
        with self.assertRaises(InvalidToolCall):
            validate({'type':'command','argv':['echo','ok'],'command':'echo other'},catalog('build',True))
        with self.assertRaises(InvalidToolCall):
            validate({'type':'terminal_input','job_id':'x','data':'a'},catalog('build',False))

    async def test_unsupported_tools_never_retry_with_text_protocol(self):
        class Model:
            def __init__(self): self.calls=[]
            async def chat(self,**kwargs):
                self.calls.append(kwargs)
                if 'tools' in kwargs:raise ValueError('tools parameter is not supported')
                return {'message':{'content':'{"type":"reply","message":"hello"}'}}
        model=Model(); client=ToolClient(model,mode='ask',full_access=False)
        with self.assertRaisesRegex(ValueError,'not supported'):
            await client.chat(messages=[{'role':'system','content':'rules'}])
        self.assertEqual(client.protocol,'native');self.assertEqual(len(model.calls),1)
        self.assertIn('tools',model.calls[0])

    async def test_plain_json_actions_are_never_executed_or_repaired(self):
        raw={'message':{'content':json.dumps({'type':'command','command':'touch forbidden'})}}
        model=_SequenceLlm(raw,raw,raw)
        with mock.patch.object(chat_loop,'run_argv_in_session',new_callable=mock.AsyncMock) as execute:
            result=await self.turn(self.task(),model)
        self.assertFalse(result['ok']);self.assertEqual(result['error']['code'],'spudex_invalid_tool_call')
        execute.assert_not_awaited();self.assertEqual(len(model.calls),3)
        self.assertTrue(all(call.get('tools') for call in model.calls))
        self.assertFalse(hasattr(chat_loop,'_repair_spudex_decision'))

    def test_saved_legacy_preference_cannot_reenable_old_protocol(self):
        from spudex.settings import normalize_spudex_settings
        for value in ('legacy','auto','native'):
            saved=normalize_spudex_settings({'tool_calling':value})
            self.assertNotIn('tool_calling',saved)

    async def test_invalid_native_calls_do_not_execute_or_mutate_request(self):
        class Model:
            calls=[]
            async def chat(self,**kwargs):
                self.calls.append(kwargs)
                return {'message':{'tool_calls':[{'function':{'name':'command','arguments':{'argv':'wrong type'}}}]}}
        sid=self.task();model=Model()
        with mock.patch.object(chat_loop,'run_argv_in_session',new_callable=mock.AsyncMock) as execute:
            result=await self.turn(sid,model,message='ssh exact-user@host -p 2207')
        self.assertFalse(result['ok']);execute.assert_not_awaited();self.assertEqual(len(model.calls),3)
        for call in model.calls:
            self.assertIn('ssh exact-user@host -p 2207',call['messages'][-1]['content'])

    async def test_preliminary_command_runs_as_part_of_the_native_task(self):
        sid = self.task()
        first = {"type": "command", "effect": "observe", "argv": ["projectctl", "status", "--project=chosen"],
                 "reason": "Checking project status."}
        second = {"type": "command", "effect": "observe", "argv": ["projectctl", "usage", "--project=chosen"],
                  "reason": "Measuring project usage."}
        model = _SequenceLlm(
            json.dumps(first), json.dumps(second),
            '{"type":"reply","message":"Status and usage collected.","outcome":"completed"}',
            '{"continue":false}',
        )
        command = mock.AsyncMock(side_effect=[
            {"ok": True, "status": "succeeded", "stdout": "Healthy"},
            {"ok": True, "status": "succeeded", "stdout": "12 GB"},
        ])
        progress = mock.Mock()
        with mock.patch.object(chat_loop, "run_argv_in_session", command):
            result = await self.turn(sid, model, message="Report status and usage for project chosen.",
                                     progress_callback=progress)

        self.assertTrue(result["ok"])
        self.assertEqual([call.kwargs["argv"] for call in command.await_args_list], [first["argv"], second["argv"]])
        payload = json.loads(model.calls[1]["messages"][-1]["content"])
        self.assertEqual(payload["commands_this_turn"][0]["stdout"], "Healthy")
        statuses = [call.args[3] for call in progress.call_args_list]
        self.assertEqual([row["text"] for row in statuses if row["phase"] == "spudex_planning"],
                         ["Preparing the Terminal task."])
        self.assertEqual([row["text"] for row in statuses if row["phase"] == "spudex_action"],
                         ["Checking project status.", "Measuring project usage."])

    async def test_validation_feedback_allows_different_corrected_arguments(self):
        class Model:
            def __init__(self):self.outputs=[{'name':'read_file','arguments':{'path':7}},{'name':'read_file','arguments':{'path':'x','unexpected':True}},{'name':'read_file','arguments':{}},{'name':'reply','arguments':{'message':'Understood.','outcome':'answer'}}]
            async def chat(self,**kwargs):return {'message':{'tool_calls':[{'function':self.outputs.pop(0)}]}}
        result=await self.turn(self.task(),Model(),mode='ask')
        self.assertTrue(result['ok'])
        action=validate({'type':'command','argv':['echo','ok'],'command':None},catalog('build',True))
        self.assertNotIn('command',action)
        with self.assertRaisesRegex(InvalidToolCall,'unexpected'):
            validate({'type':'read_file','path':'x','unexpected':None},catalog('build',True))

    async def test_compaction_preserves_exact_user_facts_and_owned_archive(self):
        sid=self.task();model=_SequenceLlm('Observed output summarized.')
        budget=ContextBudget(sid,model,{'context_window_tokens':4096});await budget.resolve()
        exact='Use user_name@192.0.2.11 port 2227 with file /a/b c.txt'
        payload={'message':exact,'task_context':{'user_request':exact,'conversation':[{'role':'user','content':'correction: port 2227'}]},'session_context':[{'stream':'user','text':exact}], 'commands_this_turn':[{'stdout':'x'*30000}], 'saved_plan':[], 'memory_summary':'Keep exact values'}
        compact,_,_=await budget.prepare('Rules',payload,[])
        self.assertEqual(compact['message'],exact);self.assertEqual(compact['task_context']['user_request'],exact)
        self.assertEqual(compact['session_context'][0]['text'],exact)
        archive=compact['context_checkpoint']['archive_id']
        first=read_archive(sid,archive,0,1000)
        self.assertIn(exact,first['content'])
        with self.assertRaises(ValueError):read_archive(self.task(),archive)
        with self.assertRaises(ValueError):read_archive(sid,'../../other')
        folder=runner._paths(sid)[0].with_suffix('.context')
        await runner.close_spudex_session(sid);self.assertFalse(folder.exists())

    async def test_oversized_original_request_is_saved_not_truncated(self):
        sid=self.task();budget=ContextBudget(sid,_SequenceLlm(),{'context_window_tokens':2048});await budget.resolve()
        with self.assertRaisesRegex(ValueError,'original request'):
            await budget.prepare('rules',{'message':'exact '*3000},[])
        self.assertTrue(runner.get_spudex_session(sid)['context_archives'])

    async def test_question_and_answer_resume_same_task(self):
        sid=self.task()
        result=await self.turn(sid,_SequenceLlm(json.dumps({'type':'ask_user','question':'Which target?','choices':['A','B']})))
        question=result['data']['question'];self.assertEqual(runner.get_spudex_session(sid)['status'],'waiting_input')
        with self.assertRaises(ValueError):queue_input(sid,'A',question_id='stale')
        queue_input(sid,'B',question_id=question['id'])
        model=_SequenceLlm(json.dumps({'type':'reply','outcome':'answer','message':'Target B selected.'}))
        result=await self.turn(sid,model,message='B',mode='ask')
        self.assertTrue(result['ok']);self.assertEqual(result['data']['session_id'],sid)
        payload=json.loads(model.calls[0]['messages'][1]['content'])
        self.assertEqual(payload['steering_history'][-1]['text'],'B');self.assertEqual(payload['original_goal'],'Original task')

    async def test_steering_during_planning_discards_stale_action(self):
        sid=self.task();started=asyncio.Event();release=asyncio.Event()
        class Model:
            calls=[]
            async def chat(self,**kwargs):
                self.calls.append(kwargs)
                if len(self.calls)==1:
                    started.set();await release.wait()
                    return fixtures._native_response({'type':'command','command':'touch forbidden'})
                return fixtures._native_response({'type':'reply','outcome':'answer','message':'Paused as requested.'})
        model=Model();task=asyncio.create_task(self.turn(sid,model))
        await started.wait();queue_input(sid,'Pause; do not change files.');release.set()
        with mock.patch.object(chat_loop,'run_argv_in_session',new_callable=mock.AsyncMock) as execute:
            result=await task
        self.assertTrue(result['ok']);execute.assert_not_awaited()
        payload=json.loads(model.calls[1]['messages'][1]['content']);self.assertEqual(payload['message'],'Pause; do not change files.')

    async def test_native_observations_are_sent_as_matching_tool_results(self):
        class Model:
            calls=[]
            async def chat(self,**kwargs):
                self.calls.append(kwargs)
                return {'message':{'tool_calls':[{'id':'fixture-call','function':{'name':'read_file','arguments':{'path':'config.json'}}}]}}
        model=Model();client=ToolClient(model,mode='build',full_access=True)
        await client.chat(messages=[{'role':'system','content':'rules'},{'role':'user','content':'request'}])
        client.observe({'ok':True,'content':'exact observed content'})
        await client.chat(messages=[{'role':'system','content':'rules'},{'role':'user','content':'latest state'}])
        self.assertEqual(model.calls[-1]['messages'][-3]['tool_calls'][0]['id'],'fixture-call')
        self.assertEqual(model.calls[-1]['messages'][-2]['tool_call_id'],'fixture-call')
        self.assertIn('exact observed content',model.calls[-1]['messages'][-2]['content'])
        self.assertEqual(model.calls[-1]['messages'][-1]['content'],'latest state')
        client.steer();self.assertFalse(client.history);self.assertIsNone(client.pending)

    async def test_no_progress_guard_leaves_successful_distinct_work_unlimited(self):
        guard=StallGuard()
        for index in range(100):
            await guard.observe({'type':'command','argv':['echo',str(index)]},{'ok':True,'stdout':str(index)})
        for _ in range(5):await guard.observe({'type':'read_file','path':'same'},{'ok':True,'content':'unchanged'})
        with self.assertRaises(StalledTask):await guard.observe({'type':'read_file','path':'same'},{'ok':True,'content':'unchanged'})

    async def test_failure_guard_stops_identical_failure_but_not_job_waits(self):
        guard=StallGuard();action={'type':'command','argv':['false']};failed={'ok':False,'returncode':1,'stderr':'same failure'}
        await guard.observe(action,failed)
        self.assertTrue(await guard.observe({**action,'reason':'Different narration'},failed))
        for _ in range(70):await guard.observe({'type':'job_poll'},{'ok':True,'status':'running','entries':[]})
        with self.assertRaises(StalledTask):await guard.observe(action,failed)
        guard.reset();await guard.observe(action,failed)
        await guard.observe({'type':'command','argv':['repair']},{'ok':True})
        self.assertEqual(await guard.observe(action,failed),'')

    async def test_repeated_shell_failure_returns_saved_blocked_task(self):
        sid=self.task();action=json.dumps({'type':'command','argv':['false']});model=_SequenceLlm(action,action,action)
        with mock.patch.object(chat_loop,'run_argv_in_session',new_callable=mock.AsyncMock,return_value={'ok':False,'returncode':1,'stderr':'same failure'}):
            result=await self.turn(sid,model)
        self.assertEqual(result['error']['code'],'spudex_task_stalled');self.assertEqual(runner.get_spudex_session(sid)['status'],'blocked')

    async def test_interactive_retries_need_new_output_while_plain_polling_can_wait(self):
        guard = StallGuard()
        result = {"ok": True, "job_id": "shell", "status": "running"}
        for index in range(12):
            action = {"type": "terminal_input", "job_id": "shell", "data": "continue\n"}
            note = await guard.observe(action, {
                **result, "entries": [{"text": f"Processed record {index}"}], "input_delivered": True,
            })
            self.assertFalse(note)
        poll = {"type": "job_poll", "job_id": "shell"}
        for _ in range(70):
            self.assertFalse(await guard.observe(poll, {**result, "entries": []}))

        evidence = {**result, "entries": [{"text": "\x1b[31mInput refused\x1b[0m\r\nTry again: "}], "input_delivered": True}
        for index in range(6):
            await guard.observe({**action, "data": f"retry {index}"}, evidence)
        with self.assertRaises(StalledTask):
            await guard.observe({**action, "data": "another retry"}, evidence)

if __name__=='__main__':unittest.main()
