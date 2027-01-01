"""Single-process VoiceStudio bridge for an outbound, authenticated GPU connection."""
import asyncio
import base64
import hmac
import io
import json
import logging
import os
import secrets
import time
import wave
from contextlib import asynccontextmanager, aclosing
from contextvars import ContextVar
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.exceptions import RequestValidationError
from fastapi.security import HTTPBearer
from fastapi import Depends
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import AudioContent
from pydantic import BaseModel, ConfigDict, Field

from .control import Control

log = logging.getLogger('uvicorn.error')
user = ContextVar('principal', default='')
JARVIS = 'da278cfe'
NAME = 'Jarvis PT - teste 5s'
NDJSON = 'application/x-ndjson'


class Speech(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra='forbid')
    text: str = Field(min_length=1, max_length=1000)
    profile_id: str = Field(default=JARVIS, pattern=r'^[a-zA-Z0-9_-]{1,64}$')
    language: str = Field(default='pt', pattern=r'^[a-zA-Z-]{2,16}$')


class Recording(BaseModel):
    audio_base64: str = Field(min_length=32, max_length=2800000)
    language: str = Field(default='pt', pattern=r'^[a-zA-Z-]{2,16}$')


class Clone(Recording):
    name: str = Field(min_length=1, max_length=80)
    ref_text: str = Field(default='', max_length=2000)
    consent: bool


def operator():
    if user.get() != 'operator':
        raise HTTPException(403, 'operator required')


class Bridge:
    def __init__(self):
        self.socket = None
        self.job = None
        self.ready = {}
        self.control = Control()

    def status(self):
        return {**self.ready, 'connected': self.socket is not None,
                'busy': self.job is not None, 'jarvis': self.ready.get('jarvis', False)}

    async def worker(self, ws: WebSocket):
        if ws.headers.get('origin') or self.socket or not os.getenv('VOICE_WORKER_PUBLIC'):
            return await ws.close(code=1008)
        await ws.accept()
        try:
            challenge = 'VoiceStudio gateway v1 ' + secrets.token_hex(32)
            await ws.send_text(challenge)
            signature = await asyncio.wait_for(ws.receive_text(), 8)
            key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(os.environ['VOICE_WORKER_PUBLIC']))
            key.verify(bytes.fromhex(signature), challenge.encode())
            ready = await asyncio.wait_for(ws.receive_json(), 8)
            if self.socket or ready.get('device') != 'cuda' or ready.get('engine') != 'omnivoice':
                return await ws.close(code=1008)
            self.ready = dict(device='cuda', source='kaggle', engine='omnivoice',
                              profile_id=JARVIS, voice=NAME, jarvis=ready.get('jarvis') is True,
                              stt=ready.get('stt') is True)
            self.socket = ws
            await ws.send_text('ready')
            log.info(json.dumps(dict(event='worker_connected', **self.ready)))
            while True:
                message = await ws.receive_json()
                job = self.job
                if job and message.get('id') == job['id']:
                    job['queue'].put_nowait(message)
        except Exception:
            log.info('{"event":"worker_disconnected"}')
        finally:
            if self.socket is ws:
                self.socket = None
                self.ready = {}
                self.fail_job()
            try:
                await ws.close()
            except RuntimeError:
                pass

    def fail_job(self):
        if self.job:
            queue = self.job['queue']
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait({'error': True})

    async def stop(self):
        if not self.job or (user.get() != 'operator' and user.get() != self.job['owner']):
            return {'stopped': False}
        self.fail_job()
        return {'stopped': True}

    async def request(self, op, **payload):
        ws = self.socket
        if not ws:
            raise HTTPException(503, 'GPU offline')
        if self.job:
            raise HTTPException(409, 'GPU busy')
        job_id = str(uuid4())
        q = asyncio.Queue(maxsize=128)
        self.job = dict(id=job_id, queue=q, owner=user.get())
        complete = False
        started = time.monotonic()
        try:
            await ws.send_json(dict(op=op, id=job_id, **payload))
            while True:
                remaining = 85 - (time.monotonic() - started)
                packet = await asyncio.wait_for(q.get(), min(remaining, 60))
                if packet.get('error'):
                    raise HTTPException(503, 'GPU operation failed or stopped')
                complete = 'result' in packet
                yield packet
                if complete:
                    return
        except TimeoutError:
            raise HTTPException(504, 'GPU timeout') from None
        finally:
            self.job = None
            if not complete and self.socket is ws:
                try:
                    await asyncio.wait_for(ws.send_json({'op':'stop','id':job_id}), 2)
                except Exception:
                    pass
            log.info(json.dumps(dict(event='voice_job', op=op, ok=complete,
                                     ms=round((time.monotonic()-started)*1000))))

    async def rpc(self, op, **payload):
        async with aclosing(self.request(op, **payload)) as stream:
            return (await anext(stream))['result']

    async def pcm(self, speech):
        if speech.profile_id == JARVIS and not self.ready.get('jarvis'):
            raise HTTPException(503, 'Jarvis profile offline')
        count = 0
        audible = False
        start = time.monotonic()
        async with aclosing(self.request('speak', **speech.model_dump())) as stream:
            async for packet in stream:
                if 'result' in packet:
                    if not audible or count < 4800 or packet['result']['samples'] != count // 2:
                        raise HTTPException(502, 'Incomplete PCM')
                    return
                data = base64.b64decode(packet['pcm'], validate=True)
                if not count:
                    log.info(json.dumps(dict(event='first_pcm', ms=round((time.monotonic()-start)*1000))))
                count += len(data)
                if not data or len(data) % 2 or count > 5900000:
                    raise HTTPException(502, 'Invalid PCM')
                audible = audible or any(data)
                yield data

    async def wav(self, speech):
        out = io.BytesIO()
        with wave.open(out, 'wb') as w:
            w.setparams((1, 2, 24000, 0, 'NONE', ''))
            async with aclosing(self.pcm(speech)) as chunks:
                async for chunk in chunks:
                    w.writeframesraw(chunk)
        return out.getvalue()


def create_app():
    bridge = Bridge()
    keys = json.loads(os.environ['VOICE_AGENT_KEYS'])
    if isinstance(keys, dict) and os.getenv('VOICE_PANEL_KEY'):
        if 'dashboard' in keys:
            raise ValueError('dashboard is reserved for the panel')
        keys['dashboard'] = os.environ['VOICE_PANEL_KEY']
    if (not isinstance(keys, dict) or not keys or len(set(keys.values())) != len(keys)
            or any(not name or not isinstance(k, str) or len(k) < 32 or not k.isascii()
                   for name,k in keys.items())):
        raise ValueError('Configure distinct, strong agent keys')
    host = os.getenv('VOICE_HOST') or os.getenv('RENDER_EXTERNAL_HOSTNAME') or '127.0.0.1:*'
    mcp = FastMCP('VoiceStudio', stateless_http=True, json_response=True,
                  streamable_http_path='/mcp', transport_security=TransportSecuritySettings(
                      enable_dns_rebinding_protection=True, allowed_hosts=[host]))
    mcp_app = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(app):
        async with mcp.session_manager.run():
            tasks = []
            if os.getenv('VOICE_CHECK_MCP') == '1' and keys.get('jarvis'):
                from .diagnostics import after_start
                args = (int(os.environ['PORT']),host,keys['jarvis'])
                tasks.append(asyncio.create_task(after_start(*args)))
                if os.getenv('VOICE_TEST_WAV') == '1':
                    from .diagnostics import check_on_connection
                    until = int(os.getenv('VOICE_TEST_UNTIL','0'))
                    tasks.append(asyncio.create_task(check_on_connection(
                        bridge,*args,keys.get('dashboard'),until)))
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    api = FastAPI(title='VoiceStudio GPU', lifespan=lifespan)
    api.websocket('/v1/worker')(bridge.worker)
    auth = [Depends(HTTPBearer())]

    @api.middleware('http')
    async def gate(request: Request, call_next):
        if request.url.path in ('/healthz','/docs','/openapi.json','/redoc'):
            return await call_next(request)
        if request.headers.get('origin') and request.headers['origin'] != 'https://' + host:
            return Response(status_code=403)
        credential = request.headers.get('authorization','').encode()
        name = next((n for n,k in keys.items() if hmac.compare_digest(
            credential, ('Bearer '+k).encode())), None)
        if not name:
            return Response(status_code=401, headers={'WWW-Authenticate':'Bearer'})
        if name == 'dashboard' and (request.method, request.url.path) not in {
            ('GET', '/v1/status'), ('POST', '/v1/speech'), ('POST', '/v1/transcriptions'),
        }:
            return Response(status_code=403)
        if request.method == 'POST':
            length = request.headers.get('content-length','')
            if not length.isdigit() or len(length) > 8 or int(length) > 3200000:
                return Response(status_code=413)
        token = user.set(name)
        try:
            response = await call_next(request)
            response.headers['Cache-Control'] = 'no-store'
            return response
        finally:
            user.reset(token)

    @api.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse({'error':'invalid input'}, 422)

    @api.get('/healthz')
    async def live():
        return {'alive': True}

    @api.get('/v1/status', dependencies=auth)
    async def voice_status() -> dict:
        return bridge.status()

    @api.get('/v1/voices', dependencies=auth)
    async def voice_list() -> list[dict]:
        return await bridge.rpc('list')

    @api.post('/v1/voices', dependencies=auth)
    async def voice_clone(reference: Clone) -> dict:
        operator()
        if not reference.consent:
            raise HTTPException(403, 'Consent required')
        return await bridge.rpc('clone', **reference.model_dump())

    @api.post('/v1/transcriptions', dependencies=auth)
    async def voice_transcribe(recording: Recording) -> dict:
        if not bridge.ready.get('stt'):
            raise HTTPException(503, 'Transcription offline')
        return await bridge.rpc('transcribe', **recording.model_dump())

    @api.post('/v1/stop', dependencies=auth)
    async def voice_stop() -> dict:
        return await bridge.stop()

    @api.post('/v1/gpu/start', dependencies=auth)
    async def gpu_start() -> dict:
        operator()
        try:
            return await bridge.control.start(lambda: bridge.socket is not None)
        except Exception:
            raise HTTPException(503, 'Kaggle start not confirmed') from None

    @api.post('/v1/gpu/stop', dependencies=auth)
    async def gpu_stop() -> dict:
        operator()
        if not bridge.socket:
            return {'state':'offline'}
        if bridge.job:
            raise HTTPException(409, 'Stop speech before disconnecting GPU')
        await bridge.socket.send_json({'op':'shutdown'})
        return {'state':'shutdown_requested'}

    @api.post('/v1/speech', dependencies=auth, response_class=Response, responses={
        200:{'content':{'audio/wav':{}, NDJSON:{}}}})
    async def speech(data: Speech, request: Request):
        if user.get() == 'dashboard' and data.profile_id != JARVIS:
            raise HTTPException(403, 'Unexpected dashboard profile')
        headers = {'X-Voice-Profile': data.profile_id, 'X-Accel-Buffering':'no'}
        if NDJSON not in request.headers.get('accept',''):
            return Response(await bridge.wav(data), media_type='audio/wav', headers=headers)

        async def frames():
            samples = 0
            try:
                async with aclosing(bridge.pcm(data)) as stream:
                    async for chunk in stream:
                        samples += len(chunk)//2
                        yield json.dumps(dict(type='audio',pcm=base64.b64encode(chunk).decode()))+'\n'
                yield json.dumps(dict(type='done',samples=samples))+'\n'
            except HTTPException:
                yield '{"type":"error"}\n'
        if not bridge.socket or bridge.job:
            raise HTTPException(503, 'GPU unavailable')
        return StreamingResponse(frames(), media_type=NDJSON, headers=headers)

    @mcp.tool(structured_output=False)
    async def voice_speak(text: str, profile_id: str = JARVIS, language: str = 'pt'):
        """Generate marked speech from an installed voice profile. Returns WAV."""
        audio = await bridge.wav(Speech(text=text, profile_id=profile_id, language=language))
        return [AudioContent(type='audio', data=base64.b64encode(audio).decode(), mimeType='audio/wav')]

    for fn in (voice_status, voice_list, voice_transcribe, voice_clone, voice_stop, gpu_start, gpu_stop):
        mcp.tool()(fn)
    mcp.tool(name='gpu_status')(voice_status)
    mcp.tool(name='voice_health')(voice_status)
    api.mount('/', mcp_app)
    return api
