"""Opt-in, read-only check using the official MCP client against the running server."""
import asyncio
import json
import logging
import time

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

TOOLS = {'voice_speak', 'voice_clone', 'voice_list', 'voice_transcribe', 'voice_stop',
         'voice_health', 'voice_status', 'gpu_start', 'gpu_stop', 'gpu_status'}


async def check_mcp(port: int, host: str, key: str):
    # Keep this credential inside the service, even if an HTTP proxy is configured.
    url = f'http://127.0.0.1:{port}/mcp'
    headers = {'Host':host,'Authorization':'Bearer '+key}
    start = time.monotonic()
    async with asyncio.timeout(12):
        async with httpx.AsyncClient(headers=headers, trust_env=False, follow_redirects=False) as client:
            async with streamable_http_client(url,http_client=client) as (read,write,_):
                async with ClientSession(read,write) as session:
                    await session.initialize()
                    tools = {tool.name for tool in (await session.list_tools()).tools}
                    if not TOOLS <= tools:
                        raise ValueError('MCP tools missing')
                    status = await session.call_tool('voice_status',{})
                    if status.isError:
                        raise ValueError('MCP status unavailable')
                    state = json.loads(status.content[0].text)
                    if type(state.get('connected')) is not bool or type(state.get('jarvis')) is not bool:
                        raise ValueError('Unknown worker status')
    return dict(event='mcp_startup', authenticated=True, tools=len(tools),
                connected=state['connected'], jarvis=state['jarvis'],
                ms=round((time.monotonic()-start)*1000))


async def after_start(port, host, key):
    logger = logging.getLogger('uvicorn.error')
    for delay in (0.5, 2, 5):
        await asyncio.sleep(delay)
        try:
            result = await check_mcp(port, host, key)
            logger.info(json.dumps(result))
            return
        except Exception:
            # SDK tracebacks can contain sensitive request metadata.
            continue
    logger.error('{"event":"mcp_startup","verified":false}')


async def speech_check(port, host, key):
    """One short, private MCP synthesis. Never log the recording or the request."""
    import base64
    import io
    import wave

    headers = {'Host':host, 'Authorization':'Bearer '+key}
    async with asyncio.timeout(95), httpx.AsyncClient(
            headers=headers, trust_env=False, follow_redirects=False, timeout=90) as client:
        async with streamable_http_client(f'http://127.0.0.1:{port}/mcp',http_client=client) as (read,write,_):
            async with ClientSession(read,write) as session:
                await session.initialize()
                state = await session.call_tool('voice_status',{})
                status = json.loads(state.content[0].text)
                if (not status.get('jarvis') or status.get('busy') or status.get('device')!='cuda'
                        or status.get('profile_id')!='da278cfe' or status.get('source')!='kaggle'):
                    raise RuntimeError('Voice unavailable')
                start = time.monotonic()
                result = await session.call_tool('voice_speak',{'text':'Olá, Max. Aqui é o Jarvis.'})
                elapsed = round((time.monotonic()-start)*1000)
                if result.isError or len(result.content)!=1 or result.content[0].type!='audio':
                    raise ValueError('No MCP audio')
                raw = base64.b64decode(result.content[0].data,validate=True)
                with wave.open(io.BytesIO(raw),'rb') as wav:
                    frames = wav.getnframes()
                    pcm = wav.readframes(frames)
                    if ((wav.getframerate(), wav.getnchannels(), wav.getsampwidth())!=(24000,1,2)
                            or frames<2400 or len(pcm)!=2*frames or not any(pcm)):
                        raise ValueError('Invalid PCM')
                return dict(event='mcp_wav', samples=frames, bytes=len(raw), total_ms=elapsed)


async def check_on_connection(bridge, port, host, key, panel_key, until):
    logger = logging.getLogger('uvicorn.error')
    while not bridge.status()['jarvis'] or bridge.status()['busy']:
        if time.time() >= until:
            return
        await asyncio.sleep(1)
    checks=[('mcp_wav',speech_check,key),('panel_pcm',stream_check,panel_key)]
    for event, check, credential in checks:
        if time.time()>=until or not credential or bridge.status()['busy']:
            return
        try:
            logger.info(json.dumps(await check(port,host,credential)))
        except Exception:
            logger.error(json.dumps(dict(event=event,verified=False)))


async def stream_check(port, host, key):
    """Validate the panel's HTTP contract over the bound server, without persisting PCM."""
    import base64
    headers={'Host':host,'Authorization':'Bearer '+key,'Accept':'application/x-ndjson'}
    async with asyncio.timeout(95), httpx.AsyncClient(
            headers=headers,trust_env=False,follow_redirects=False,timeout=90) as client:
        start=time.monotonic()
        first=None
        samples=blocks=0
        done=audible=False
        async with client.stream('POST',f'http://127.0.0.1:{port}/v1/speech',
                                 json={'text':'Olá, Max. A voz chega em partes.','language':'pt'}) as res:
            res.raise_for_status()
            if (res.headers.get('x-voice-profile')!='da278cfe' or
                    not res.headers.get('content-type','').startswith('application/x-ndjson')):
                raise ValueError('Unexpected speech response')
            async for line in res.aiter_lines():
                event=json.loads(line)
                if done:
                    raise ValueError('Frame after completion')
                if event.get('type')=='audio':
                    data=base64.b64decode(event['pcm'],validate=True)
                    if not data or len(data)%2:
                        raise ValueError('Invalid PCM')
                    first=first or time.monotonic()
                    samples+=len(data)//2
                    audible=audible or any(data)
                    blocks+=1
                elif event.get('type')=='done' and event['samples']==samples:
                    done=True
                else:
                    raise ValueError('Invalid stream')
        if not (done and audible and first and samples>=2400 and blocks>=2):
            raise ValueError('Missing or incomplete audio stream')
        return dict(event='panel_pcm',samples=samples,blocks=blocks,first_ms=round((first-start)*1000),
                    total_ms=round((time.monotonic()-start)*1000))
