#!/usr/bin/env python3
"""Run the production controller relay with a slow/failing trainer endpoint."""
from __future__ import annotations

import ast
import asyncio
import functools
from pathlib import Path
import struct
import sys
import types
import unittest
from unittest.mock import patch

from test_streamed_wake_audio import packet, stream
from test_chunked_wake_audio import chunk, recording_frames

ROOT=Path(__file__).resolve().parents[1]
NATIVE=(ROOT/"tater_voice").exists()

class Response:
    def __init__(self, fixture):self.f=fixture
    async def __aenter__(self):
        self.f.entered.set();await self.f.release.wait();return self
    async def __aexit__(self,*args):pass
    def raise_for_status(self):
        if self.f.fail:raise OSError("trainer unavailable")

class Client:
    def __init__(self,fixture,**kwargs):self.f=fixture
    async def __aenter__(self):return self
    async def __aexit__(self,*args):pass
    def stream(self,method,target,**kwargs):
        assert method=="POST";return self.post(target,**kwargs)
    def post(self,target,**kwargs):
        self.f.posts.append((target,kwargs));return Response(self.f)

class Fixture:
    def __init__(self):
        self.queue=asyncio.Queue();self.entered=asyncio.Event();self.release=asyncio.Event()
        self.posts=[];self.verifications=[];self.fail=False
        self.ws=types.SimpleNamespace(closed=False,send_json=self.send_json)
        self.logger=types.SimpleNamespace(info=lambda *a:None)
        self.caps={"wake_audio_streaming_version":1}
        self.package="tater_voice" if NATIVE else "custom_components.tater_satellite"
        package=types.ModuleType(self.package)
        package.__path__=[str(ROOT/("tater_voice" if NATIVE else "custom_components/tater_satellite"))]
        self.modules={self.package:package,self.package+".wake_audio_stream":stream}
        if not NATIVE:
            parent=types.ModuleType("custom_components");parent.__path__=[str(ROOT/"custom_components")]
            self.modules["custom_components"]=parent
        self.env={"__name__":self.package+".relay_test","__package__":self.package,"asyncio":asyncio}
        if NATIVE:
            settings=types.ModuleType(self.package+".native_live_settings")
            settings.settings_snapshot=lambda selector:{"trainer_app_url":"http://trainer.example:8789"}
            self.modules[settings.__name__]=settings
            httpx=types.ModuleType("httpx")
            httpx.AsyncClient=lambda **kwargs:Client(self,**kwargs);httpx.Timeout=lambda *args,**kwargs:None
            self.modules["httpx"]=httpx
            self.clients={"native:atom":{"websocket":self.ws,"hello":{"capabilities":self.caps,"device_name":"Atom Office"}}}
            self.env.update(_clients=self.clients,_clients_lock=asyncio.Lock(),
                _message_payload=lambda x:x.get("payload",x),_capabilities=lambda x:x.get("capabilities",{}),
                _text=lambda x:str(x or ""),_vp=lambda:types.SimpleNamespace(logger=self.logger),
                _queue_command=lambda q,msg:q.put_nowait(msg),_envelope=lambda kind,data:{"type":kind,"payload":data},
                _handle_wake_verifier_packet=self.verify_native)
            source=ROOT/"tater_voice/native_satellite.py";signature="_handle_streamed_wake_audio"
        else:
            self.runtime=types.SimpleNamespace(capabilities=self.caps,record={"name":"Atom Office"},
                device_id="atom",websocket=self.ws,send_lock=asyncio.Lock(),server_base_url="http://bridge:8123",
                effective_settings=lambda:{"trainer_app_url":"http://trainer.example:8789"})
            self.manager=types.SimpleNamespace(hass=None,public_base_url=lambda:"http://bridge:8123",
                _async_handle_wake_verifier_packet=self.verify_bridge)
            self.env.update(text=lambda x:str(x or ""),envelope=lambda kind,data:{"type":kind,"payload":data},
                _LOGGER=self.logger,async_get_clientsession=lambda hass:Client(self),ClientTimeout=lambda **kwargs:None)
            source=ROOT/"custom_components/tater_satellite/manager.py";signature="_async_handle_streamed_wake_audio"
        node=next(n for n in ast.walk(ast.parse(source.read_text())) if isinstance(n,ast.AsyncFunctionDef) and n.name==signature)
        future=ast.ImportFrom(module="__future__",names=[ast.alias(name="annotations")],level=0)
        module=ast.fix_missing_locations(ast.Module(body=[future,node],type_ignores=[]))
        exec(compile(module,str(source),"exec"),self.env)
        self.fn=self.env[signature]

    async def send_json(self,message):self.queue.put_nowait(message)
    async def verify_native(self,selector,data,queue,websocket):
        self.verifications.append(data)
        await self.send_json({"type":"wake.verify.result","payload":{"request_id":99,"accepted":True,"available":True}})
    async def verify_bridge(self,runtime,data,websocket,_mode_override=None):
        assert _mode_override in {"observe","enforce"}
        await self.verify_native("",data,self.queue,websocket)
    async def handle(self,data):
        if NATIVE:await self.fn("native:atom",data,self.queue,self.ws)
        else:await self.fn(self.manager,self.runtime,data,self.ws)
    def running(self):
        if NATIVE:return self.clients["native:atom"].get("wake_capture_relay_running",False)
        return getattr(self.runtime,"wake_capture_relay_running",False)
    def messages(self):
        result=[]
        while not self.queue.empty():result.append(self.queue.get_nowait())
        return result

class RelayTests(unittest.IsolatedAsyncioTestCase):
    async def test_verification_finishes_while_trainer_is_still_waiting(self):
        f=Fixture()
        with patch.dict(sys.modules,f.modules):
            task=asyncio.create_task(f.handle(packet()))
            await asyncio.wait_for(f.entered.wait(),2)
            messages=f.messages()
            self.assertEqual([m["type"] for m in messages],["wake.verify.result"])
            self.assertTrue(f.running())
            converted=f.verifications[0]
            self.assertEqual(struct.unpack_from("<4sBBHIII",converted),(b"TWV1",1,1,1,99,16000,16000))
            self.assertEqual(converted[20:],b"\x01\x02"*16000)
            # A second clip may still verify, but cannot grow the upload queue.
            other=bytearray(packet());other[8:12]=struct.pack("<I",100)
            await f.handle(other)
            self.assertEqual(len(f.posts),1)
            busy=next(m for m in f.messages() if m["type"]=="wake.capture.result")
            self.assertFalse(busy["payload"]["ok"])
            f.release.set();await task
            result=next(m for m in f.messages() if m["type"]=="wake.capture.result")
            self.assertTrue(result["payload"]["ok"])
            self.assertFalse(f.running())
            target,kwargs=f.posts[0]
            self.assertEqual(target,"http://trainer.example:8789/api/upload_captured_audio_raw")
            self.assertEqual(kwargs.get("content",kwargs.get("data")),b"\x01\x02"*24000)
            self.assertEqual(kwargs["headers"]["X-Event-Type"],"wake_detected")

    async def test_close_capture_avoids_stt_and_http_failure_is_reported(self):
        f=Fixture();f.fail=True;f.release.set()
        with patch.dict(sys.modules,f.modules):await f.handle(packet(flags=8))
        self.assertFalse(f.verifications or f.running())
        self.assertEqual(f.posts[0][1]["headers"]["X-Event-Type"],"close_miss")
        response=f.messages()[0]
        self.assertEqual(response["type"],"wake.capture.result")
        self.assertFalse(response["payload"]["ok"])

    async def test_malformed_audio_never_reaches_stt_or_trainer(self):
        f=Fixture()
        with patch.dict(sys.modules,f.modules):await f.handle(packet()[:-1])
        self.assertFalse(f.posts or f.verifications)
        replies=f.messages();self.assertEqual(len(replies),2)
        self.assertFalse(replies[1]["payload"]["ok"])
        self.assertFalse(replies[0]["payload"]["available"])

    async def test_unsupported_controller_capability_rejects_capture(self):
        f=Fixture();f.caps.clear()
        with patch.dict(sys.modules,f.modules):await f.handle(packet(flags=4))
        self.assertFalse(f.posts or f.running())
        self.assertFalse(f.messages()[0]["payload"]["ok"])

class ChunkedRelayTests(unittest.IsolatedAsyncioTestCase):
    async def test_early_stt_full_training_and_second_check_during_upload(self):
        f=Fixture();f.caps["wake_audio_streaming_version"]=2
        frames,pcm=recording_frames()
        with patch.dict(sys.modules,f.modules):
            for frame in frames[:-1]:await f.handle(frame)
            self.assertEqual(len(f.verifications),1)
            self.assertEqual(f.verifications[0][20:],pcm[-32000:])
            self.assertFalse(f.posts)
            task=asyncio.create_task(f.handle(frames[-1]))
            await asyncio.wait_for(f.entered.wait(),2)
            self.assertFalse(task.done())
            second,_=recording_frames(flags=3,request_id=100,samples=8000,window=8000)
            for frame in second:await f.handle(frame)
            self.assertEqual(len(f.verifications),2)
            self.assertFalse(task.done())
            f.release.set();await task
        self.assertEqual(len(f.posts),1)
        body=f.posts[0][1].get("content",f.posts[0][1].get("data"))
        self.assertEqual(body,pcm)
        self.assertEqual(f.posts[0][1]["headers"]["X-Notes"],"Tater native streamed capture")
        self.assertTrue(next(m for m in f.messages() if m["type"]=="wake.capture.result")["payload"]["ok"])

    async def test_close_miss_and_bad_chunk_cleanup(self):
        f=Fixture();f.caps["wake_audio_streaming_version"]=2;f.release.set()
        frames,pcm=recording_frames(flags=8,window=0)
        with patch.dict(sys.modules,f.modules):
            for frame in frames:await f.handle(frame)
        self.assertFalse(f.verifications)
        self.assertEqual(f.posts[0][1].get("content",f.posts[0][1].get("data")),pcm)
        f=Fixture();f.caps["wake_audio_streaming_version"]=2
        with patch.dict(sys.modules,f.modules):
            await f.handle(chunk(stream.BEGIN))
            await f.handle(chunk(stream.DATA,offset=0,body=b"\0\0"))
        self.assertFalse(f.posts or f.verifications)
        replies=f.messages();self.assertEqual(len(replies),2)
        self.assertFalse(replies[0]["payload"]["available"])

    async def test_bad_training_chunk_does_not_fail_open_a_dispatched_check(self):
        f=Fixture();f.caps["wake_audio_streaming_version"]=2
        frames,_=recording_frames()
        with patch.dict(sys.modules,f.modules):
            for frame in frames[:33]:await f.handle(frame)
            self.assertEqual(len(f.verifications),1)
            f.messages()
            await f.handle(chunk(stream.END)) # Optional prefix is missing.
        self.assertFalse(f.posts)
        replies=f.messages()
        self.assertEqual([r["type"] for r in replies],["wake.capture.result"])
        self.assertFalse(replies[0]["payload"]["ok"])

    @unittest.skipUnless(NATIVE, "Native registry lifecycle")
    async def test_expiry_and_disconnect_release_native_assembly(self):
        f=Fixture();now=[0.0];assembly=stream.ChunkAssembler(clock=lambda:now[0])
        assembly.feed(chunk(stream.BEGIN))
        row=f.clients["native:atom"];row.update(connected=True,wake_audio_assembler=assembly)
        f.env.update(_now=lambda:1,_schedule_media_disconnect_abort=lambda *a,**k:None,
            _notify_state_change=lambda *a:None,_upsert_registry_from_hello=lambda *a,**k:None)
        module=types.ModuleType(f.package+".native_bluetooth");module.disconnected=lambda _:None
        f.modules[module.__name__]=module
        tree=ast.parse((ROOT/"tater_voice/native_satellite.py").read_text())
        nodes=[n for n in tree.body if isinstance(n,ast.AsyncFunctionDef)
               and n.name in {"_record_client_activity","_mark_disconnected"}]
        future=ast.ImportFrom(module="__future__",names=[ast.alias(name="annotations")],level=0)
        exec(compile(ast.fix_missing_locations(ast.Module(body=[future,*nodes],type_ignores=[])),"<lifecycle>","exec"),f.env)
        with patch.dict(sys.modules,f.modules):
            self.assertFalse(await f.env["_record_client_activity"]("native:atom",object(),recover=False))
            self.assertTrue(assembly.jobs)
            now[0]=91
            self.assertTrue(await f.env["_record_client_activity"]("native:atom",f.ws,recover=False))
            self.assertFalse(assembly.jobs)
            assembly.feed(chunk(stream.BEGIN,request_id=100))
            await f.env["_mark_disconnected"]("native:atom","disconnect",websocket=object())
            self.assertIn("wake_audio_assembler",row)
            await f.env["_mark_disconnected"]("native:atom","disconnect",websocket=f.ws)
            self.assertNotIn("wake_audio_assembler",row)

    async def test_requires_v2_negotiation_and_current_connection(self):
        f=Fixture()
        with patch.dict(sys.modules,f.modules):await f.handle(chunk(stream.BEGIN))
        self.assertFalse(f.posts or f.verifications)
        self.assertEqual(len(f.messages()),2)
        f=Fixture();f.caps["wake_audio_streaming_version"]=2
        if NATIVE:f.clients["native:atom"]["websocket"]=object()
        else:f.runtime.websocket=object()
        with patch.dict(sys.modules,f.modules):await f.handle(chunk(stream.BEGIN))
        self.assertFalse(f.posts or f.verifications or f.messages())

if __name__=="__main__":unittest.main()
