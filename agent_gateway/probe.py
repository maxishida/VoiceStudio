"""Private operator smoke test. No generated audio, reference data or tokens in logs."""
import base64
import json
import os
import time
import wave
from urllib.parse import urlsplit

import httpx

from .server import JARVIS, NAME, NDJSON


def check():
    origin = os.environ['VOICE_STUDIO_URL']
    url = urlsplit(origin)
    if url.scheme != 'https' or url.username or url.query or url.fragment or url.path:
        raise ValueError('Use a trusted HTTPS origin')
    headers = {'Authorization':'Bearer '+os.environ['VOICE_STUDIO_KEY']}
    with httpx.Client(base_url=origin, headers=headers, timeout=90, follow_redirects=False) as client:
        status = client.get('/v1/status').raise_for_status().json()
        if not (status['jarvis'] and status['device']=='cuda' and status['source']=='kaggle'
                and status['profile_id']==JARVIS and status['voice']==NAME):
            raise RuntimeError('GPU or profile unavailable')
        for run in range(2):
            requested = time.perf_counter()
            first = None
            data = bytearray()
            done = False
            blocks = 0
            with client.stream('POST','/v1/speech', headers={'Accept':NDJSON},
                               json={'text':'Olá, Max. Aqui é o Jarvis.', 'profile_id':JARVIS}) as res:
                res.raise_for_status()
                if res.headers.get('x-voice-profile') != JARVIS:
                    raise RuntimeError('Unexpected profile')
                for line in res.iter_lines():
                    frame = json.loads(line)
                    if done:
                        raise RuntimeError('Extra frame')
                    if frame['type']=='audio':
                        data.extend(base64.b64decode(frame['pcm'],validate=True))
                        first = first or time.perf_counter()
                        blocks += 1
                    elif frame['type']=='done' and frame['samples']*2==len(data):
                        done = True
                    else:
                        raise RuntimeError('Bad stream')
            if not done or not first or len(data)<4800 or not any(data):
                raise RuntimeError('Empty or truncated recording')
            print(json.dumps(dict(run=run+1,first_ms=round((first-requested)*1000),
                                  total_ms=round((time.perf_counter()-requested)*1000),
                                  blocks=blocks,seconds=len(data)/48000)))
            if os.getenv('VOICE_PRIVATE_OUTPUT'):
                with open(os.path.join(os.environ['VOICE_PRIVATE_OUTPUT'],f'jarvis-{run}.wav'),'xb') as f:
                    with wave.open(f,'wb') as w:
                        w.setparams((1,2,24000,0,'NONE',''))
                        w.writeframes(data)


if __name__ == '__main__':
    check()
