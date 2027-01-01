"""Operator-only starts. A retry after uncertain push must never spawn a second job."""
import asyncio
import json
import os
import re
import time
from pathlib import Path

SLUG = 'maxmllermateusishida/caju-jarvis-voz'


async def cli(*args):
    env = {k: os.environ[k] for k in ('HOME', 'PATH', 'KAGGLE_API_TOKEN') if k in os.environ}
    proc = await asyncio.create_subprocess_exec(
        'kaggle', 'kernels', *args, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, env=env,
    )
    try:
        output, _ = await asyncio.wait_for(proc.communicate(), 60)
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    if proc.returncode:
        raise RuntimeError('Kaggle command failed')
    return output.decode(errors='replace')


def terminal(status):
    # Accept only a terminal status, never a CLI warning ending in "error".
    return bool(re.fullmatch(
        r'''(?i)(?:(?:[.\w/-]+ has status |status:\s*)['"]?)?(?:kernelworkerstatus\.)?(?:complete|error|cancelled|canceled)['".\s]*''',
        status.strip()))


class Control:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_start = 0

    async def start(self, connected):
        directory = os.getenv('VOICE_NOTEBOOK_DIR')
        if not directory or not os.getenv('KAGGLE_API_TOKEN'):
            return {'state': 'disabled'}
        async with self.lock:
            if connected():
                return {'state': 'connected'}
            if time.monotonic() < self.next_start:
                return {'state': 'cooldown'}
            folder = Path(directory).resolve(strict=True)
            meta = json.loads((folder / 'kernel-metadata.json').read_text())
            if (meta.get('id') != SLUG or meta.get('kernel_type') != 'notebook'
                    or str(meta.get('is_private')).lower() != 'true'
                    or str(meta.get('enable_gpu')).lower() != 'true'
                    or (folder / meta['code_file']).resolve(strict=True).parent != folder):
                raise ValueError('Unexpected notebook metadata')
            status = await cli('status', SLUG)
            # Unknown, queued, rate limited and active states fail closed.
            if not terminal(status):
                return {'state': 'active_or_unknown'}
            if connected():
                return {'state': 'connected'}
            self.next_start = time.monotonic() + 900
            await cli('push', '-p', str(folder), '--timeout', '3600')
            return {'state': 'submitted', 'ready': False}
