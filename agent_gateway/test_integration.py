"""Local transport tests. The fixture is deliberately not a GPU quality gate."""
import asyncio
import base64
import json
import os
import secrets
import socket
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiohttp
from aiohttp import web
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
import uvicorn

from . import worker
from .control import Control, SLUG
from .server import create_app, NAME, JARVIS, NDJSON

PCM = bytes([1,2])*4800


class ServerCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.key = Ed25519PrivateKey.generate()
        self.keys = {name:secrets.token_hex(32) for name in ['agent','operator','other']}
        self.auth = lambda n: {'Authorization':'Bearer '+self.keys[n]}
        env = patch.dict(os.environ, {'VOICE_AGENT_KEYS':json.dumps(self.keys),
                         'VOICE_WORKER_PUBLIC':self.key.public_key().public_bytes_raw().hex(),
                         'VOICE_HOST':'127.0.0.1:*', 'VOICE_CHECK_MCP':'0', 'VOICE_PANEL_KEY':getattr(self,'panel_key','')})
        env.start()
        self.addCleanup(env.stop)
        sock = socket.socket()
        sock.bind(('127.0.0.1',0))
        self.port = sock.getsockname()[1]
        self.origin = 'http://127.0.0.1:' + str(self.port)
        self.server = uvicorn.Server(uvicorn.Config(create_app(), log_level='error',ws='websockets-sansio'))
        self.server_task = asyncio.create_task(self.server.serve(sockets=[sock]))
        async with asyncio.timeout(5):
            while not self.server.started:
                await asyncio.sleep(.02)
        self.http = httpx.AsyncClient(base_url=self.origin,headers=self.auth('agent'),trust_env=False)
        self.tasks = []
        self.requests = []
        self.until = asyncio.Event()

    async def asyncTearDown(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks,return_exceptions=True)
        await self.http.aclose()
        self.server.should_exit = True
        await self.server_task

    async def connect(self):
        connected = asyncio.Event()
        async def serve():
            async with aiohttp.ClientSession() as c:
                async with c.ws_connect(self.origin+'/v1/worker') as ws:
                    challenge = await ws.receive_str()
                    await ws.send_str(self.key.sign(challenge.encode()).hex())
                    await ws.send_json(dict(device='cuda',engine='omnivoice',jarvis=True,stt=True))
                    self.assertEqual(await ws.receive_str(),'ready')
                    connected.set()
                    async for m in ws:
                        job = json.loads(m.data)
                        self.requests.append(job['op'])
                        if job['op']=='shutdown':
                            return
                        if job['op']=='stop':
                            continue
                        if job['op']=='speak':
                            if job['text']=='wait':
                                self.until.set()
                                continue
                            for block in (PCM[:4800],PCM[4800:]):
                                await ws.send_json(dict(id=job['id'],pcm=base64.b64encode(block).decode()))
                            result = dict(samples=1 if job['text']=='bad' else len(PCM)//2)
                        else:
                            result = [dict(id=JARVIS,name=NAME)]
                        await ws.send_json(dict(id=job['id'],result=result))
        self.tasks.append(asyncio.create_task(serve()))
        await asyncio.wait_for(connected.wait(),3)


class TestBridge(ServerCase):
    async def test_mcp_diagnostic_before_and_after_connection(self):
        from .diagnostics import check_mcp
        host='127.0.0.1:'+str(self.port)
        cold=await check_mcp(self.port,host,self.keys['agent'])
        self.assertTrue(cold['authenticated'])
        self.assertFalse(cold['connected'])
        await self.connect()
        warm=await check_mcp(self.port,host,self.keys['agent'])
        self.assertTrue(warm['connected'])
        self.assertTrue(warm['jarvis'])
        self.assertEqual(self.requests,[])

    async def test_timed_stream_diagnostic(self):
        from .diagnostics import check_on_connection, stream_check
        await self.connect()
        args=(self.port,'127.0.0.1:'+str(self.port),self.keys['agent'])
        data=await stream_check(*args)
        self.assertEqual(data['blocks'],2)
        self.assertEqual(data['samples'],4800)
        self.assertLessEqual(data['first_ms'],data['total_ms'])
        class Connected:
            def status(self):
                return {'busy':False,'jarvis':True}
        await check_on_connection(Connected(),*args,self.keys['other'],0)
        self.assertEqual(self.requests,['speak'])

    async def test_opt_in_mcp_audio(self):
        from .diagnostics import speech_check
        args=(self.port,'127.0.0.1:'+str(self.port),self.keys['agent'])
        with self.assertRaises(ExceptionGroup) as denied:
            await speech_check(*args)
        self.assertIsNotNone(denied.exception.subgroup(RuntimeError))
        await self.connect()
        sample=await speech_check(*args)
        self.assertEqual(sample['samples'],4800)
        self.assertEqual(sample['bytes'],len(PCM)+44)
        self.assertEqual(self.requests,['speak'])

    async def test_auth_and_mcp(self):
        for path in ('/v1/status','/mcp'):
            r=await self.http.get(path,headers={'Authorization':'Bearer invalid'})
            self.assertEqual(r.status_code,401)
        self.assertEqual((await self.http.post('/v1/gpu/start')).status_code,403)
        self.assertEqual((await self.http.post('/v1/speech',json=dict(text='hi'))).status_code,503)
        await self.connect()
        async with streamable_http_client(self.origin+'/mcp',http_client=self.http) as (read,write,_):
            async with ClientSession(read,write) as session:
                await session.initialize()
                names={t.name for t in (await session.list_tools()).tools}
                self.assertEqual(len(names),10)
                denied=await session.call_tool('gpu_stop',{})
                self.assertTrue(denied.isError)
                result=await session.call_tool('voice_speak',{'text':'teste'})
                self.assertFalse(result.isError)
                self.assertEqual(base64.b64decode(result.content[0].data)[44:],PCM)

    async def test_stream_and_reconnect(self):
        await self.connect()
        r=await self.http.post('/v1/speech',json=dict(text='teste'),headers={'Accept':NDJSON})
        frames=list(map(json.loads,r.text.splitlines()))
        self.assertEqual([f['type'] for f in frames],['audio','audio','done'])
        self.assertEqual(b''.join(base64.b64decode(f['pcm']) for f in frames[:-1]),PCM)
        self.assertEqual(frames[-1]['samples'],4800)
        self.assertEqual((await self.http.post('/v1/speech',json=dict(text='bad'))).status_code,502)
        await self.http.post('/v1/gpu/stop',headers=self.auth('operator'))
        await asyncio.wait_for(self.tasks[-1],2)
        async with asyncio.timeout(2):
            while (await self.http.get('/v1/status')).json()['connected']:
                await asyncio.sleep(.01)
        await self.connect()
        self.assertTrue((await self.http.get('/v1/status')).json()['jarvis'])

    async def test_cancel_and_isolation(self):
        await self.connect()
        pending=asyncio.create_task(self.http.post('/v1/speech',json=dict(text='wait')))
        await asyncio.wait_for(self.until.wait(),2)
        self.assertFalse((await self.http.post('/v1/stop',headers=self.auth('other'))).json()['stopped'])
        self.assertEqual((await self.http.get('/v1/voices')).status_code,409)
        self.assertTrue((await self.http.post('/v1/stop')).json()['stopped'])
        self.assertEqual((await pending).status_code,503)
        self.assertEqual((await self.http.get('/v1/voices')).json()[0]['name'],NAME)
        self.assertEqual(self.requests,['speak','stop','list'])

    async def test_worker_native_contract(self):
        app=web.Application()
        async def profiles(req):
            return web.json_response([dict(name=NAME,id=JARVIS,kind='clone',audio_url='/audio')])
        async def speech(req):
            ws=web.WebSocketResponse()
            await ws.prepare(req)
            request=await ws.receive_json()
            self.assertEqual(request['voice'],JARVIS)
            await ws.send_json(dict(type='start',format='pcm16',sample_rate=24000,channels=1,engine='omnivoice'))
            await ws.send_bytes(PCM)
            await ws.send_json(dict(type='done',samples=4800,sample_rate=24000))
            return ws
        async def upload(req):
            form=await req.post()
            clone=req.path=='/profiles'
            self.assertTrue(form['ref_audio' if clone else 'audio'].file.read().startswith(b'RIFF'))
            return web.json_response(dict(id='new',name='Test') if clone else dict(text='ok'))
        app.router.add_get('/profiles',profiles)
        app.router.add_get('/ws/tts',speech)
        for path in ('/profiles','/transcribe'):
            app.router.add_post(path,upload)
        runner=web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner,'127.0.0.1',0).start()
        self.addAsyncCleanup(runner.cleanup)
        with patch.object(worker,'LOCAL','http://127.0.0.1:'+str(runner.addresses[0][1])):
            async with aiohttp.ClientSession() as c:
                send=AsyncMock()
                result=await worker.synth(c,send,dict(profile_id=JARVIS,text='ok',language='pt'))
                self.assertEqual(result['samples'],4800)
                self.assertEqual(base64.b64decode(send.call_args.kwargs['pcm']),PCM)
                for op in ('clone','transcribe'):
                    job=dict(op=op,consent=True,name='Test',language='pt',ref_text='ok',
                             audio_base64=base64.b64encode(b'RIFF'+PCM).decode())
                    self.assertIn('id' if op=='clone' else 'text',await worker.upload(c,job))


class TestControl(unittest.IsolatedAsyncioTestCase):
    async def test_launch_guards(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
                'VOICE_NOTEBOOK_DIR':tmp,'KAGGLE_API_TOKEN':'test'}):
            path=Path(tmp)
            (path/'voice.ipynb').touch()
            (path/'kernel-metadata.json').write_text(json.dumps(dict(
                id=SLUG,kernel_type='notebook',enable_gpu=True,is_private=True,code_file='voice.ipynb')))
            control=Control()
            with patch('agent_gateway.control.cli',AsyncMock(side_effect=['running','unknown','complete','ok'])) as cli:
                for state in ['active_or_unknown','active_or_unknown','submitted','cooldown']:
                    self.assertEqual((await control.start(lambda:False))['state'],state)
                self.assertEqual(cli.await_count,4)


class NotebookTest(unittest.TestCase):
    def test_private_copy_only(self):
        from .prepare_notebook import prepare, REVISION
        with tempfile.TemporaryDirectory() as d:
            folder=Path(d)
            meta=dict(id=SLUG,code_file='voice.ipynb',is_private=True)
            (folder/'kernel-metadata.json').write_text(json.dumps(meta))
            cells=[dict(cell_type='code',outputs=[{'test':'discard'}],source=s) for s in [
                'private', "VOICESTUDIO_COMMIT = '" + '1'*40 + "'\nPROFILE_ID='da278cfe'",
                'https://github.com/debpalash/VoiceStudio.git','restore','OUTPUT_WAV_OK',
                """VOICE_PANEL_SOURCE=''
        from kaggle_secrets import UserSecretsClient
        raw_secret = UserSecretsClient().get_secret('test')
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        studio_key = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(raw_secret))
        del raw_secret
        Path('/tmp/voice_panel.py')
"""]]
            file=folder/'voice.ipynb'
            file.write_text(json.dumps(dict(cells=cells)))
            prepare(folder,folder/'next')
            result=json.loads((folder/'next'/file.name).read_text())['cells']
            self.assertIn(REVISION,result[1]['source'])
            self.assertNotIn(REVISION,file.read_text())
            self.assertTrue(all(not c['outputs'] for c in result))
            self.assertIn('agent_gateway.worker',result[-1]['source'])
            self.assertIn("UserSecretsClient().get_secret('test')",result[-1]['source'])
            with self.assertRaises(FileExistsError):
                prepare(folder,folder/'next')


class TestDashboard(ServerCase):
    async def asyncSetUp(self):
        self.panel_key = secrets.token_urlsafe(36)
        env = patch.dict(os.environ, {'VOICE_PANEL_KEY':self.panel_key})
        env.start()
        self.addCleanup(env.stop)
        await super().asyncSetUp()

    async def test_panel_limited_to_jarvis(self):
        auth = {'Authorization':'Bearer '+self.panel_key}
        state = await self.http.get('/v1/status', headers=auth)
        self.assertEqual(state.status_code,200)
        self.assertFalse(state.json()['connected'])
        for path in ('/mcp','/v1/voices','/v1/gpu/start'):
            self.assertEqual((await self.http.post(path,headers=auth,json={})).status_code,403)
        await self.connect()
        r=await self.http.post('/v1/speech',json=dict(text='oi',profile_id='other'),headers=auth)
        self.assertEqual(r.status_code,403)
        r=await self.http.post('/v1/speech',json=dict(text='oi'),headers=auth)
        self.assertEqual(r.content[44:],PCM)

    async def test_disconnected_listener_releases_job(self):
        await self.connect()
        http=httpx.AsyncClient(headers=self.auth('agent'),timeout=4,trust_env=False)
        async with http:
            async with http.stream('POST',self.origin+'/v1/speech',headers={'Accept':NDJSON},
                                   json={'text':'wait'}) as r:
                self.assertEqual(r.status_code,200)
                await asyncio.wait_for(self.until.wait(),2)
        async with asyncio.timeout(2):
            while (await self.http.get('/v1/status')).json()['busy']:
                await asyncio.sleep(.05)
        self.assertIn('stop',self.requests)


class TestWindow(unittest.IsolatedAsyncioTestCase):
    async def test_jst_window(self):
        from .window import launch, parse
        from .prepare_notebook import REVISION, GATEWAY
        from .control import terminal
        self.assertFalse(terminal('network error'))
        self.assertTrue(terminal('owner/slug has status "KernelWorkerStatus.COMPLETE"'))
        start=parse('2027-01-02T23:45')
        end=parse('2027-01-03T00:15')
        self.assertEqual(start.utcoffset().total_seconds(),32400)
        self.assertEqual(await launch(start,end,lambda:end),'outside_window')
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
                'VOICE_NOTEBOOK_DIR':tmp,'VOICE_WINDOW_STATE':tmp,'KAGGLE_API_TOKEN':'test'}):
            folder=Path(tmp)
            (folder/'kernel-metadata.json').write_text(json.dumps(dict(id=SLUG,enable_gpu=True,
                kernel_type='notebook',is_private=True,enable_internet=True,code_file='v.ipynb')))
            cells=[dict(cell_type='code',source=x) for x in ['intro',REVISION+' da278cfe',
                'github.com/maxishida/VoiceStudio.git','restore','OUTPUT_WAV_OK',
                GATEWAY+' agent_gateway.worker get_secret() limit=3300']]
            (folder/'v.ipynb').write_text(json.dumps(dict(cells=cells)))
            async def command(*args):
                if args[0]=='status':
                    return 'complete'
                self.assertEqual(args[-1],'1800')
                copy=json.loads((Path(args[2])/'v.ipynb').read_text())['cells']
                self.assertIn(str(int(end.timestamp())),copy[1]['source'])
                self.assertIn('_voice_end - time.time()',copy[5]['source'])
                raise TimeoutError()
            with patch('agent_gateway.window.cli',AsyncMock(return_value='queued')) as waiting:
                self.assertEqual(await launch(start,end,lambda:start),'active_or_unknown')
                self.assertEqual(waiting.await_count,1)
            with patch('agent_gateway.window.cli',AsyncMock(side_effect=command)):
                with self.assertRaises(TimeoutError):
                    await launch(start,end,lambda:start)
                self.assertEqual(await launch(start,end,lambda:start),'already_attempted')
            self.assertNotIn('_voice_end',(folder/'v.ipynb').read_text())
