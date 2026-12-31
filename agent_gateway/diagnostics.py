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
