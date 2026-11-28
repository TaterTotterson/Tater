#!/usr/bin/env python3
"""Use real local HTTP clients against the production wake-capture handlers."""
from __future__ import annotations

import asyncio
import sys
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web
import httpx

from test_streamed_wake_relay import Fixture, NATIVE
from test_chunked_wake_audio import recording_frames
from test_ranged_wake_audio import frames as ranged_frames


class CaptureHTTPTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_post_does_not_block_the_next_stt_check(self):
        await self.check_post(recording_frames, 2, lambda pcm: pcm)

    async def test_ranged_recording_reaches_real_http_with_exact_training_interval(self):
        await self.check_post(ranged_frames, 3, lambda pcm: pcm[640:96640])

    async def check_post(self, make_frames, version, capture):
        entered=asyncio.Event();release=asyncio.Event();received=[]
        async def trainer(request):
            received.append((dict(request.headers),await request.read()))
            entered.set();await release.wait()
            return web.json_response({"ok":True})
        app=web.Application();app.router.add_post('/api/upload_captured_audio_raw',trainer)
        runner=web.AppRunner(app);await runner.setup()
        site=web.TCPSite(runner,'127.0.0.1',0);await site.start()
        port=site._server.sockets[0].getsockname()[1]
        f=Fixture();f.caps['wake_audio_streaming_version']=version
        url=f'http://127.0.0.1:{port}'
        settings={'trainer_app_url':url}
        if NATIVE:
            f.modules['httpx']=httpx
            f.modules[f.package+'.native_live_settings'].settings_snapshot=lambda _:settings
        else:
            f.runtime.effective_settings=lambda:settings
        task=None
        try:
            async with aiohttp.ClientSession() as client:
                if not NATIVE:
                    f.env['async_get_clientsession']=lambda _:client
                    f.env['ClientTimeout']=aiohttp.ClientTimeout
                with patch.dict(sys.modules,f.modules):
                    frames,pcm=make_frames()
                    for frame in frames[:-1]:await f.handle(frame)
                    self.assertEqual(len(f.verifications),1)
                    self.assertFalse(received)
                    task=asyncio.create_task(f.handle(frames[-1]))
                    await asyncio.wait_for(entered.wait(),3)
                    self.assertEqual(received[0][1],capture(pcm))
                    self.assertEqual(received[0][0]['X-Event-Type'],'wake_detected')
                    self.assertEqual(received[0][0]['X-Audio-Format'],'pcm_s16le')
                    later,_=make_frames(flags=3,request_id=101,samples=32000,window=32000, **({"start":0,"capture_start":0,"capture_count":32000} if version==3 else {}))
                    for frame in later:await f.handle(frame)
                    self.assertEqual(len(f.verifications),2)
                    self.assertFalse(task.done())
                    release.set();await asyncio.wait_for(task,3)
                    capture=next(m for m in f.messages() if m['type']=='wake.capture.result')
                    self.assertTrue(capture['payload']['ok'])
        finally:
            release.set()
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)
            await runner.cleanup()


if __name__=='__main__':unittest.main()
