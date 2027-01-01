"""One-shot JST window for a private, scheduled Kaggle controller. No daemon."""
import argparse
import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from .control import SLUG, cli, terminal
from .prepare_notebook import GATEWAY, REVISION, text

JST = timezone(timedelta(hours=9))


def parse(value):
    return datetime.strptime(value, '%Y-%m-%dT%H:%M').replace(tzinfo=JST)


def bounded_copy(folder, target, end):
    meta = json.loads((folder / 'kernel-metadata.json').read_text())
    filename = meta['code_file']
    if (meta['id'] != SLUG or meta['kernel_type'] != 'notebook'
            or any(str(meta[k]).lower() != 'true' for k in ('is_private','enable_gpu','enable_internet'))
            or not filename.endswith('.ipynb') or Path(filename).name != filename
            or (folder / filename).is_symlink()):
        raise ValueError('Unexpected notebook metadata')
    doc = json.loads((folder / filename).read_text())
    cells = doc['cells']
    if (len(cells) != 6 or cells[1]['cell_type'] != 'code'
            or REVISION not in text(cells[1]) or 'da278cfe' not in text(cells[1])
            or 'github.com/maxishida/VoiceStudio.git' not in text(cells[2])
            or 'OUTPUT_WAV_OK' not in text(cells[4]) or GATEWAY not in text(cells[5])
            or 'agent_gateway.worker' not in text(cells[5])
            or 'get_secret(' not in text(cells[5]) or text(cells[5]).count('limit=3300') != 1):
        raise ValueError('Use the reviewed VoiceStudio notebook')
    for cell in cells:
        if cell['cell_type']=='code':
            cell.update(execution_count=None,outputs=[])
    cells[1]['source'] = (
        'import time\n'
        f'_voice_end = {int(end.timestamp())}\n'
        'if time.time() + 300 >= _voice_end:\n'
        '    raise RuntimeError("Insufficient time left for GPU warmup")\n'
        + text(cells[1]))
    cells[5]['source'] = text(cells[5]).replace(
        'limit=3300','limit=max(0, min(3300, _voice_end - time.time()))')
    for name, item in [('kernel-metadata.json',meta),(filename,doc)]:
        (target/name).write_text(json.dumps(item,ensure_ascii=False))


async def launch(start, end, now=lambda: datetime.now(JST)):
    if not timedelta(minutes=6) <= end-start <= timedelta(hours=1):
        raise ValueError('One window of 6 to 60 minutes with explicit JST dates')
    if now()<start or (end-now()).total_seconds()<=300:
        return 'outside_window'
    if not os.getenv('KAGGLE_API_TOKEN') or not os.getenv('VOICE_NOTEBOOK_DIR'):
        return 'disabled'
    folder=Path(os.environ['VOICE_NOTEBOOK_DIR']).resolve(strict=True)
    with TemporaryDirectory() as tmp:
        bounded_copy(folder,Path(tmp),end)
        state=Path(os.environ['VOICE_WINDOW_STATE']).resolve(strict=True)
        # Pre-existing private persistent directory, shared by controller invocations.
        try:
            with (state/'voice-window.lock').open('x') as lock:
                lock.write(start.isoformat())
        except FileExistsError:
            return 'locked'
        try:
            # Only a known terminal state permits submission. Never retry uncertain pushes.
            if not terminal(await cli('status',SLUG)):
                return 'active_or_unknown'
            seconds=int((end-now()).total_seconds())
            if seconds<=300 or seconds>3600:
                return 'outside_window'
            try:
                (state/start.strftime('voice-%Y%m%d-%H%M')).touch(mode=0o600,exist_ok=False)
            except FileExistsError:
                return 'already_attempted'
            await cli('push','-p',tmp,'--accelerator','NvidiaTeslaT4','--timeout',str(seconds))
            return 'submitted'
        finally:
            (state/'voice-window.lock').unlink()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('start',type=parse)
    parser.add_argument('end',type=parse)
    args=parser.parse_args()
    print(json.dumps({'state':asyncio.run(launch(args.start,args.end))}))
