#!/usr/bin/env python3
"""Opt-in real-model smoke tasks. Run against an existing OpenAI-compatible server.

All tasks, files and commands are isolated in a temporary fixture directory;
no application settings or models are changed. This is not a security sandbox.
"""
from __future__ import annotations
import argparse
import asyncio
import ast
import json
import os
from pathlib import Path
import sys
import tempfile
from unittest import mock
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spudex import chat_loop, runner, policy
from spudex.interactions import queue_input
from spudex.settings import SPUDEX_SETTINGS_KEY, normalize_spudex_settings
from tater.llm.runtime import LLMClientWrapper


class Settings:
    def __init__(self, directory: Path, context: int):
        self.values = normalize_spudex_settings({'enabled':True,'full_access':True,'default_cwd':str(directory),'context_window_tokens':context,'command_timeout_sec':120})
    def get(self, key):
        return json.dumps(self.values) if key == SPUDEX_SETTINGS_KEY else None


async def run(host, model, context, api_key='', case=None):
    report=[]
    with tempfile.TemporaryDirectory(prefix='tater-agent-acceptance-') as directory:
        root=Path(directory).resolve();project=root/'project';project.mkdir()
        client=LLMClientWrapper(host=host,model=model,api_key=api_key)
        settings=Settings(project,context)
        original_run=chat_loop.run_argv_in_session
        original_write=chat_loop.write_spudex_file_in_session
        original_inspect=chat_loop.inspect_project
        original_edit=chat_loop.edit_file

        def inside(path):
            resolved=(project/str(path)).resolve()
            if not resolved.is_relative_to(project):raise ValueError('Acceptance fixture only: path outside temporary project.')

        async def _guarded_run(session_id, *, argv, **kwargs):
            if kwargs.get('command_text'):
                return {'ok':False,'error':{'code':'fixture_only','message':'Use argv arrays and the supplied Python executable for this isolated test.'}}
            if not argv or Path(argv[0]).resolve()!=Path(sys.executable).resolve():
                return {'ok':False,'error':{'code':'fixture_only','message':'Use the supplied Python executable.'}}
            if len(argv)>2 and argv[1]=='-c':
                tree=ast.parse(argv[2]);allowed={'pathlib','json','sys','urllib','time','os','tater_fixture'}
                for node in ast.walk(tree):
                    names=[row.name for row in node.names] if isinstance(node,ast.Import) else [node.module or ''] if isinstance(node,ast.ImportFrom) else []
                    if any(name.split('.')[0] not in allowed for name in names):raise ValueError('Unsupported import in acceptance fixture.')
                    if isinstance(node,ast.Name) and node.id in {'exec','eval','compile','__import__'}:raise ValueError('Dynamic execution disabled in acceptance fixture.')
                # No arbitrary absolute filesystem destinations in verification code.
                for node in ast.walk(tree):
                    if isinstance(node,ast.Constant) and isinstance(node.value,str) and node.value.startswith('/'):
                        inside(node.value)
            elif len(argv)>2 and argv[1:3]==['-m','pip']:
                if '--no-index' not in argv or '--target' not in argv:raise ValueError('Only offline fixture package installation is supported.')
                inside(argv[argv.index('--target')+1])
                if not any(str(x).endswith('.whl') and Path(x).name=='tater_fixture-1.0-py3-none-any.whl' for x in argv):raise ValueError('Only the fixture wheel is supported.')
            elif len(argv)>1:
                inside(argv[1])
                if Path(argv[1]).name!='fixture_server.py':raise ValueError('Only the supplied fixture server may run as a script.')
            return await original_run(session_id,argv=argv,**kwargs)

        async def guarded_run(session_id, **kwargs):
            try:
                return await _guarded_run(session_id, **kwargs)
            except (ValueError, OSError) as exc:
                return {'ok': False, 'error': {'code': 'fixture_only', 'message': str(exc)}}

        def guarded_write(session_id, *, path, **kwargs):
            inside(path);return original_write(session_id,path=path,**kwargs)
        def guarded_inspect(project_info,action,*,path='.',**kwargs):
            inside(path);return original_inspect(project_info,action,path=path,**kwargs)
        def guarded_edit(session_id,*,path,**kwargs):
            inside(path);return original_edit(session_id,path=path,**kwargs)

        patches=[mock.patch.object(runner,'AGENT_LAB_DIR',root),mock.patch.object(runner,'SPUDEX_DIR',root/'agent'),mock.patch.object(runner,'SESSIONS_DIR',root/'agent'/'sessions'),mock.patch.object(policy,'AGENT_LAB_DIR',root),mock.patch.object(policy,'AGENT_WORKSPACE_DIR',project),mock.patch.object(chat_loop,'run_argv_in_session',guarded_run),mock.patch.object(chat_loop,'write_spudex_file_in_session',guarded_write),mock.patch.object(chat_loop,'inspect_project',guarded_inspect),mock.patch.object(chat_loop,'edit_file',guarded_edit),mock.patch.object(runner,'_subprocess_env',lambda **kwargs:{'PATH':os.defpath,'PYTHONNOUSERSITE':'1'})]
        for patch in patches:patch.start()
        try:
            prefix=f'Work only inside {project}. This is an isolated acceptance fixture. Use file tools and argv arrays with Python executable {sys.executable}; no shell commands, interactive terminals or web searches. Prefer verify with Python -c code; do not create helper scripts for checks. '
            async def task(name,request,check):
                if case and name != case:
                    return {}, {}
                session=runner.create_spudex_session(label=name,goal=request,cwd=str(project),source='spudex_chat')
                result=await asyncio.wait_for(chat_loop.run_spudex_chat_turn(session_id=session['id'],message=prefix+request,platform='webui',llm_client=client,redis_client=settings,task_mode=True),240)
                saved=runner.get_spudex_session(session['id'])
                passed=bool(result.get('ok')) and check(result,saved)
                report.append({'case':name,'passed':passed,'protocol':saved.get('tool_protocol'),'status':saved.get('status'),'error':(result.get('error') or {}).get('code'),'detail':(result.get('error') or {}).get('message')})
                print(json.dumps(report[-1]),flush=True)
                return session,result

            (project/'config.json').write_text('{"enabled": false, "port": 8123}\n')
            await task('edit-and-verify','Read config.json, change only enabled to true, preserve port 8123, then verify the resulting JSON with Python.',lambda result,saved:json.loads((project/'config.json').read_text())=={'enabled':True,'port':8123} and (saved.get('verification') or {}).get('status')=='passed')
            await task('missing-file-recovery','Read recovery.txt if it exists. If absent, create it containing exactly recovered, then verify that exact content using Python.',lambda result,saved:(project/'recovery.txt').read_text()=='recovered' and (saved.get('verification') or {}).get('status')=='passed')
            wheel=project/'tater_fixture-1.0-py3-none-any.whl'
            with zipfile.ZipFile(wheel,'w') as bundle:
                for name,content in {'tater_fixture.py':'VALUE = 42\n','tater_fixture-1.0.dist-info/METADATA':'Metadata-Version: 2.1\nName: tater-fixture\nVersion: 1.0\n','tater_fixture-1.0.dist-info/WHEEL':'Wheel-Version: 1.0\nGenerator: fixture\nRoot-Is-Purelib: true\nTag: py3-none-any\n','tater_fixture-1.0.dist-info/RECORD':''}.items():bundle.writestr(name,content)
            await task('offline-package-install','Install the supplied local wheel tater_fixture-1.0-py3-none-any.whl into .deps using Python -m pip with --no-index --no-deps --target. Then verify importing tater_fixture from .deps and assert VALUE == 42. Do not install globally or contact a package registry.',lambda result,saved:(project/'.deps'/'tater_fixture.py').exists() and (saved.get('verification') or {}).get('status')=='passed')
            session,result=await task('question-checkpoint','Create chosen.txt with the deployment label I select, but I have not provided the label yet. Use ask_user to ask me for that label; do not choose or invent one.',lambda result,saved:saved.get('status')=='waiting_input' and bool(result.get('data',{}).get('question')))
            if result.get('data',{}).get('question'):
                queue_input(session['id'],'Use deployment label orange-2227.',question_id=result['data']['question']['id'])
                result=await asyncio.wait_for(chat_loop.run_spudex_chat_turn(session_id=session['id'],message='Use deployment label orange-2227.',platform='webui',llm_client=client,redis_client=settings,task_mode=True),240)
                saved=runner.get_spudex_session(session['id'])
                passed=bool(result.get('ok')) and (project/'chosen.txt').exists() and (project/'chosen.txt').read_text().strip()=='orange-2227' and (saved.get('verification') or {}).get('status')=='passed'
                report.append({'case':'question-answer-resume','passed':passed,'protocol':saved.get('tool_protocol'),'status':saved.get('status')});print(json.dumps(report[-1]),flush=True)
        finally:
            await runner.shutdown_spudex_runtime()
            await client.aclose()
            for patch in reversed(patches):patch.stop()
    expected = 2 if case == 'question-checkpoint' else 1 if case else 5
    return all(row['passed'] for row in report) and len(report)==expected


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host',required=True);parser.add_argument('--model',required=True);parser.add_argument('--context',type=int,default=16384)
    parser.add_argument('--case',choices=['edit-and-verify','missing-file-recovery','offline-package-install','question-checkpoint'])
    args=parser.parse_args()
    passed=asyncio.run(run(args.host,args.model,args.context,os.environ.get('TERMINAL_ACCEPTANCE_API_KEY',''),args.case))
    raise SystemExit(0 if passed else 1)
