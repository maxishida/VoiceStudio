"""Create a private copy of the six-cell voice notebook. Never runs or uploads it."""
import argparse
import ast
import json
import re
from pathlib import Path

from .control import SLUG

# Reviewed worker and unchanged native backend in this fork.
REVISION = 'da98077cddf47494d0117ef743ef3a3b2f114fd0'
GATEWAY = 'wss://voicestudio-agents-max-staging.onrender.com/v1/worker'


def text(cell):
    return ''.join(cell['source'])


def prepare(source, destination):
    meta = json.loads((source/'kernel-metadata.json').read_text())
    file = Path(meta['code_file'])
    if (meta['id'] != SLUG or str(meta['is_private']).lower() != 'true'
            or file.name != str(file) or file.suffix != '.ipynb'):
        raise ValueError('Expected a private voice notebook')
    data = json.loads((source/file).read_text())
    cells = data['cells']
    if (len(cells) != 6 or 'da278cfe' not in text(cells[1])
            or 'VOICE_PANEL_SOURCE' not in text(cells[5])
            or 'OUTPUT_WAV_OK' not in text(cells[4])):
        raise ValueError('Unknown notebook structure, review before adapting')
    for cell in cells:
        if cell['cell_type']=='code':
            cell.update(execution_count=None,outputs=[])
        cell['source']=text(cell)
    cells[0]['source'] = '# VoiceStudio GPU (private)\nRuns only after the original license, profile and synthesis checks.'
    cells[1]['source'],pins=re.subn(
        r"""(?m)^VOICESTUDIO_COMMIT\s*=\s*['"][a-f0-9]{40}['"]""",
        f"VOICESTUDIO_COMMIT = '{REVISION}'", cells[1]['source'])
    original='https://github.com/debpalash/VoiceStudio.git'
    if pins != 1 or cells[2]['source'].count(original) != 1:
        raise ValueError('Unknown bootstrap revision')
    cells[2]['source']=cells[2]['source'].replace(original,'https://github.com/maxishida/VoiceStudio.git')
    last=cells[5]['source']
    # Retain only the existing secret reader and key decoder, never inline key material.
    a=last.index('        from kaggle_secrets import UserSecretsClient')
    b=last.index("        Path('/tmp/voice_panel.py')",a)
    read_key=last[a:b]
    if 'UserSecretsClient().get_secret(' not in read_key or 'studio_key =' not in read_key or re.search(r'[A-Fa-f0-9]{64}',read_key):
        raise ValueError('Unexpected key source')
    cells[5]['source']=f'''import sys
try:
    if not (result.get('ok') and profile_ok and LICENSES_ALREADY_ACCEPTED):
        raise RuntimeError('Voice preflight failed')
    try:
{read_key}
    except Exception:
        raise RuntimeError('Kaggle Secret unavailable') from None
    sys.path.insert(0, '/tmp/VoiceStudio')
    from agent_gateway.worker import run
    print('VOICE_WORKER_START', flush=True)
    await run('{GATEWAY}', studio_key, licenses_ok=LICENSES_ALREADY_ACCEPTED,
              warmup_ok=result['ok'], idle=600, limit=3300)
finally:
    stop_studio()
'''
    compile(cells[5]['source'],'worker','exec',flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
    meta.update(is_private=True,enable_gpu=True)
    destination.mkdir(mode=0o700,exist_ok=False)
    for name, content in [(file,data),('kernel-metadata.json',meta)]:
        target=destination/name
        target.write_text(json.dumps(content,ensure_ascii=False))
        target.chmod(0o600)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('source',type=Path)
    parser.add_argument('destination',type=Path)
    args=parser.parse_args()
    prepare(args.source,args.destination)
