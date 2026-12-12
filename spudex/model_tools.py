"""Validated native tool calls. Text responses never authorize tool execution."""
from __future__ import annotations

import json
import uuid
from typing import Any
from tater.llm.runtime import _structured_output_matches_schema


class InvalidToolCall(ValueError):
    pass


def _s(**kwargs):return {'type':'string',**kwargs}
def _i(**kwargs):return {'type':'integer',**kwargs}

COMMON = {
    'reason':_s(maxLength=4000), 'memory_summary':_s(maxLength=12000),
    'plan':{'type':'array','maxItems':40,'items':{'type':'object','properties':{'step':_s(),'status':_s()},'required':['step','status'],'additionalProperties':False}},
}
SPECS = {
    'reply': ('Answer or report the final task outcome.', {'message':_s(), 'outcome':_s(enum=['answer','completed','failed','blocked'])}, ['message']),
    'command': (
        'Run one command. Choose observe for steps whose effects are limited to reading or diagnosing, '
        'including pipelines of read-only commands. Choose change for steps that change state or may do so. '
        'Background jobs count as changes.',
        {'argv': {'type': 'array', 'items': _s(), 'minItems': 1}, 'command': _s(),
         'effect': _s(enum=['observe', 'change']), 'background': {'type': 'boolean'}},
        [],
    ),
    'verify': ('Check the requested final state using a read-only command on the changed target or a finished owned job whose outcome proves it.', {'argv':{'type':'array','items':_s(),'minItems':1},'command':_s(),'job_id':_s(),'expected_status':_s(enum=['succeeded','stopped'])}, []),
    'read_file': ('Read a specific section of a file.', {'path':_s(),'start_line':_i(minimum=1),'line_count':_i(minimum=1,maximum=1000),'offset':_i(minimum=0)}, ['path']),
    'list_files': ('List project files.', {'path':_s()}, []),
    'search_files': ('Search text in project files.', {'path':_s(),'query':_s()}, ['query']),
    'write_file': ('Write or append a file; prefer exact edits for existing content.', {'path':_s(),'content':_s(),'append':{'type':'boolean'}}, ['path','content']),
    'edit_file': ('Replace exact text without discarding unrelated content.', {'path':_s(),'old_text':_s(),'new_text':_s(),'replace_all':{'type':'boolean'},'expected_sha256':_s()}, ['path','old_text','new_text']),
    'apply_patch': ('Apply a staged unified text patch to project files.', {'patch':_s()}, ['patch']),
    'search': ('Research current command or task guidance on the web.', {'query':_s(),'max_results':_i(minimum=1,maximum=10),'max_pages':_i(minimum=1,maximum=5),'provider':_s()}, ['query']),
    'terminal_start': ('Open a persistent interactive shell owned by this task.', {'cwd':_s()}, []),
    'terminal_input': ('Send keyboard input to an owned shell. Input delivery alone gives no command exit status.', {'job_id':_s(),'data':_s(maxLength=16384),'wait_ms':_i(minimum=0,maximum=10000)}, ['job_id','data']),
    'job_poll': ('Read owned job output. Running jobs without new output are still making progress.', {'job_id':_s(),'after_seq':_i(minimum=0),'wait_ms':_i(minimum=0,maximum=10000)}, ['job_id']),
    'job_stop': ('Stop one owned job.', {'job_id':_s()}, ['job_id']),
    'list_jobs': ('List jobs owned by this task.', {}, []),
    'read_context': ('Recover exact earlier observations from an owned context archive.', {'archive_id':_s(),'offset':_i(minimum=0),'length':_i(minimum=1,maximum=8000)}, ['archive_id']),
    'ask_user': ('Ask one necessary question, save the task and resume when answered.', {'question':_s(maxLength=4000),'choices':{'type':'array','items':_s(maxLength=300),'maxItems':8}}, ['question']),
}
READ_ONLY = {'reply','read_file','list_files','search_files','job_poll','list_jobs','ask_user','read_context'}


def catalog(mode: str, full_access: bool) -> list[dict[str, Any]]:
    tools=[]
    for name,(description,fields,required) in SPECS.items():
        if mode in {'ask','plan'} and name not in READ_ONLY:continue
        if not full_access and name in {'terminal_start','terminal_input','apply_patch'}:continue
        properties={**fields,**COMMON}
        if not full_access and name in {'command','verify'}:properties.pop('command',None)
        schema={'type':'object','properties':properties,'required':required,'additionalProperties':False}
        if name=='command':schema['oneOf']=[{'required':['argv']},{'required':['command']}] if full_access else [{'required':['argv']}]
        if name=='verify':schema['oneOf']=[{'required':[field]} for field in (['argv','command','job_id'] if full_access else ['argv','job_id'])]
        tools.append({'type':'function','function':{'name':name,'description':description,'parameters':schema}})
    return tools


def validate(action: dict[str, Any], tools: list[dict[str, Any]]) -> dict[str, Any]:
    name=str(action.get('type') or '')
    definitions={tool['function']['name']:tool['function']['parameters'] for tool in tools}
    if name not in definitions:raise InvalidToolCall(f'Tool {name!r} is unavailable in this task mode.')
    schema = definitions[name]
    for key in list(action):
        if key in schema['properties'] and action[key] is None and key not in schema.get('required', []):
            action.pop(key)
    args={key:value for key,value in action.items() if key!='type'}
    unexpected = sorted(set(args) - set(schema['properties']))
    if unexpected:
        raise InvalidToolCall(f'{name} does not accept these fields: {", ".join(unexpected)}. Use only its declared parameters.')
    missing = sorted(set(schema.get('required', [])) - set(args))
    if missing:
        raise InvalidToolCall(f'{name} is missing required fields: {", ".join(missing)}.')
    invalid = [f"{key} ({schema['properties'][key].get('type', 'value')})" for key, value in args.items() if not _structured_output_matches_schema(value, schema['properties'][key])]
    if invalid:
        raise InvalidToolCall(f'{name} has invalid fields: {", ".join(invalid)}. Match the declared types and limits.')
    if name in {'command','verify'}:
        fields=['argv','command','job_id'] if name=='verify' else ['argv','command']
        selected=[field for field in fields if field in args]
        if len(selected)!=1 or not args.get(selected[0]):raise InvalidToolCall(f'{name} requires exactly one execution target. Received fields: {", ".join(selected) or "none"}. Return only one of {", ".join(fields)} and omit the others entirely.')
    if not _structured_output_matches_schema(args,schema):raise InvalidToolCall(f'Arguments for {name} do not match its tool schema; provide one execution target.')
    for field in ('path','job_id','question','query','old_text','patch'):
        if field in args and not str(args[field]).strip():raise InvalidToolCall(f'{name}.{field} must not be empty.')
    return action


class ToolClient:
    def __init__(self, client: Any, *, mode: str, full_access: bool):
        self.client=client;self.tools=catalog(mode,full_access)
        self.protocol='native'
        self.history=[]
        self.pending=None

    def observe(self, result: dict[str, Any]):
        if self.pending is None:
            return
        assistant = self.pending
        tool = {'role': 'tool', 'tool_call_id': assistant['tool_calls'][0]['id'], 'content': json.dumps(result, ensure_ascii=False, default=str)}
        self.history.extend([assistant, tool])
        self.history = self.history[-8:]
        self.pending = None

    def steer(self):
        self.history = []
        self.pending = None

    async def chat(self, *, messages: list[dict[str, Any]], **kwargs) -> dict[str, Any]:
        request=[dict(item) for item in messages]
        if self.history:
            request=[request[0], {'role':'user','content':'Continue the task using these observed tool results.'}, *self.history, *request[1:]]
        request[0]={**request[0],'content':request[0]['content']+'\nUse exactly one of the supplied native tools. Its arguments must match the schema. Do not print the action as JSON text.'}
        prior_prompt_tokens = int(getattr(self.client, '_llm_prompt_tokens', 0) or 0)
        response=await self.client.chat(messages=request, tools=self.tools, **kwargs)
        if not isinstance(response,dict):raise InvalidToolCall('The model returned an invalid response object.')
        observed_prompt_tokens = int(getattr(self.client, '_llm_prompt_tokens', 0) or 0) - prior_prompt_tokens
        if observed_prompt_tokens > 0 and not response.get('usage'):
            response = {**response, 'usage': {'prompt_tokens': observed_prompt_tokens}}
        message=response.get('message') or {}
        if not isinstance(message,dict):raise InvalidToolCall('The model returned an invalid assistant message.')
        calls=message.get('tool_calls') or []
        if calls:
            if not isinstance(calls,list) or len(calls)!=1:raise InvalidToolCall('Choose exactly one tool at a time; no calls were executed.')
            call=calls[0]
            if not isinstance(call,dict):raise InvalidToolCall('Invalid native tool call.')
            function=call.get('function') or {}
            if not isinstance(function,dict):raise InvalidToolCall('Invalid native function.')
            name=function.get('name') or call.get('name')
            arguments=function.get('arguments',call.get('arguments',{}))
            if isinstance(arguments,str):
                try:arguments=json.loads(arguments)
                except ValueError as exc:raise InvalidToolCall('Native tool arguments are not valid JSON.') from exc
            if not isinstance(arguments,dict):raise InvalidToolCall('Native tool arguments must be an object.')
            if 'type' in arguments:raise InvalidToolCall('Tool arguments cannot override the function name.')
            self.pending={'role':'assistant','content':None,'tool_calls':[{'id':call.get('id') or 'call_'+uuid.uuid4().hex,'type':'function','function':{'name':name,'arguments':json.dumps(arguments,ensure_ascii=False)}}]}
            try:
                action=validate({**arguments,'type':name},self.tools)
            except InvalidToolCall as exc:
                self.observe({'ok':False,'error':{'code':'invalid_tool_call','message':str(exc)},'executed':False})
                raise
            return {**response,'_terminal_action':action,'_terminal_protocol':'native'}
        raise InvalidToolCall('Terminal requires a native tool call. Choose one of the supplied tools; JSON actions and plain text are not executed. Select a model that supports native tools if this continues.')
