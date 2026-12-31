"""Run as the last cell following the private notebook's native synthesis check."""
import asyncio
import base64
import json
import time
from contextlib import suppress
from urllib.parse import urlsplit

import aiohttp

LOCAL = 'http://127.0.0.1:3900'
PROFILE = 'da278cfe'
NAME = 'Jarvis PT - teste 5s'


async def get(http, path):
    async with http.get(LOCAL + path, allow_redirects=False) as response:
        response.raise_for_status()
        return await response.json()


async def profiles(http):
    rows = await get(http, '/profiles')
    return [{k: p.get(k) for k in ('id', 'name', 'language')} for p in rows
            if p.get('kind', 'clone') == 'clone' and p.get('audio_url')]


async def synth(http, send, job):
    matches = [p for p in await profiles(http) if p['id'] == job['profile_id']]
    if len(matches) != 1 or (job['profile_id'] == PROFILE and matches[0]['name'] != NAME):
        raise ValueError('profile')
    async with http.ws_connect(LOCAL + '/ws/tts', heartbeat=15) as local:
        await local.send_json(dict(text=job['text'], voice=job['profile_id'],
                                   language=job['language'], engine='omnivoice'))
        started = False
        count = 0
        async for msg in local:
            if msg.type == aiohttp.WSMsgType.BINARY:
                count += len(msg.data)
                if not started or count > 5900000 or len(msg.data) % 2:
                    raise ValueError('invalid data')
                for i in range(0, len(msg.data), 24000):
                    await send(pcm=base64.b64encode(msg.data[i:i+24000]).decode())
            elif msg.type == aiohttp.WSMsgType.TEXT:
                event = json.loads(msg.data)
                if event['type'] == 'start' and not started:
                    started = (event['sample_rate'] == 24000 and event['engine'] == 'omnivoice'
                               and event['channels'] == 1 and event['format'] == 'pcm16')
                    if not started:
                        raise ValueError('format')
                elif (event['type'] == 'done' and started and event['sample_rate'] == 24000
                      and event['samples'] == count // 2):
                    return {'samples': count // 2}
                else:
                    raise ValueError('unexpected event')
    raise ValueError('missing done')


async def upload(http, job):
    cloning = job['op'] == 'clone'
    raw = base64.b64decode(job['audio_base64'], validate=True)
    if not 0 < len(raw) <= 2100000:
        raise ValueError('size')
    suffix = {b'RIFF':'wav', b'OggS':'ogg', b'\x1aE\xdf\xa3':'webm', b'fLaC':'flac'}.get(raw[:4])
    if not suffix and raw[4:8] == b'ftyp':
        suffix = 'm4a'
    if not suffix:
        raise ValueError('unsupported recording')
    data = aiohttp.FormData()
    data.add_field('language', job['language'])
    data.add_field('ref_audio' if cloning else 'audio', raw, filename='clip.'+suffix)
    if cloning:
        if job.get('consent') is not True:
            raise ValueError('consent')
        data.add_field('kind', 'clone')
        data.add_field('name', job['name'])
        data.add_field('ref_text', job['ref_text'])
    path = '/profiles' if cloning else '/transcribe'
    async with http.post(LOCAL + path, data=data, allow_redirects=False) as response:
        response.raise_for_status()
        result = await response.json()
        return {k:result[k] for k in ('id','name')} if cloning else {'text':result['text']}


async def dispatch(http, ws, job, enable_stt):
    async def send(**kwargs):
        await ws.send_json(dict(id=job['id'], **kwargs))

    try:
        async with asyncio.timeout(80):
            op = job['op']
            if op == 'speak':
                result = await synth(http, send, job)
            elif op == 'list':
                result = await profiles(http)
            elif op == 'clone' or (op == 'transcribe' and enable_stt):
                result = await upload(http, job)
            else:
                raise ValueError('unsupported')
            await send(result=result)
    except Exception:
        if not ws.closed:
            await send(error=True)


async def run(url, key, *, licenses_ok, warmup_ok, enable_stt=False, idle=600, limit=3600):
    """Call with an Ed25519 private key read in memory from Kaggle Secrets."""
    parts = urlsplit(url)
    if (parts.scheme != 'wss' or parts.path != '/v1/worker' or parts.username or parts.query
            or parts.fragment or not licenses_ok or not warmup_ok):
        raise ValueError('invalid endpoint or incomplete preflight')
    started = last = time.monotonic()
    failures = 0
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=82, connect=10)) as http:
        while time.monotonic() - last < idle and time.monotonic() - started < limit:
            task = active = None
            try:
                health = await get(http, '/health')
                if health['engine'] != 'omnivoice' or 'cuda' not in health['device'].lower():
                    raise ValueError('CUDA not ready')
                jarvis = [p for p in await profiles(http) if p['id'] == PROFILE]
                if len(jarvis) != 1 or jarvis[0]['name'] != NAME:
                    raise ValueError('profile unavailable')
                async with http.ws_connect(url, heartbeat=15) as ws:
                    challenge = await ws.receive_str(timeout=10)
                    if not challenge.startswith('VoiceStudio gateway v1 ') or len(challenge) != 87:
                        raise ValueError('invalid challenge')
                    await ws.send_str(key.sign(challenge.encode()).hex())
                    await ws.send_json(dict(device='cuda',engine='omnivoice',jarvis=True,stt=enable_stt))
                    if await ws.receive_str(timeout=10) != 'ready':
                        raise ValueError('authentication failed')
                    failures = 0
                    while True:
                        remaining = min(last+idle, started+limit) - time.monotonic()
                        if remaining <= 0:
                            return
                        msg = await ws.receive(timeout=remaining)
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            break
                        job = json.loads(msg.data)
                        if job['op'] == 'shutdown':
                            return
                        if job['op'] == 'stop':
                            if task and job['id'] == active:
                                task.cancel()
                            continue
                        if task and not task.done():
                            with suppress(asyncio.CancelledError):
                                await task
                        if job['op'] in ('speak','clone','transcribe'):
                            last = time.monotonic()
                        active = job['id']
                        task = asyncio.create_task(dispatch(http, ws, job, enable_stt))
            except (aiohttp.ClientError, TimeoutError, OSError):
                pass
            finally:
                if task:
                    task.cancel()
                    with suppress(asyncio.CancelledError, aiohttp.ClientError):
                        await task
            failures += 1
            if failures >= 7:
                raise RuntimeError('worker connection unavailable')
            await asyncio.sleep(min(2**failures, 20, max(0, last+idle-time.monotonic())))
