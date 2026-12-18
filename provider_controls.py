"""Read only the explicit numeric projection of an operator benchmark."""
import hashlib
import json
import math
import re
from pathlib import Path

def project(config, now):
    row = dict(label=config['label'], host=config['host'], run_type='provider-control',
               state='unavailable', observed=None)
    try:
        # One atomic snapshot. This is operator evidence, never a suite grade.
        raw = (Path(config['ledger'])/'control.json').read_bytes()
        if len(raw) > 16384:
            return row
        doc = json.loads(raw)
        body = doc['control']
        if (body['id'] != config['benchmark_id'] or body['host'] != config['host']
                or body['schema'] != 'provider-control/1'
                or hashlib.sha256(json.dumps(body,sort_keys=True,allow_nan=False).encode()).hexdigest() != doc['sha256']):
            return row
        out = {}
        for field in ('observed','prompt_tokens','input_done','generated','prefill_tps',
                      'decode_tps','peak_gib','queue_s','service_s','idle_s','reserved_gib','reused'):
            v = body.get(field)
            if v is not None:
                if type(v) not in (float,int) or not math.isfinite(v) or v < 0:
                    return row
                out[field] = v
        at, state = out['observed'], body['state']
        if at > now + 5 or state not in ('queued','prefill','decode','returning','released','failed'):
            return row
        if state == 'released':
            if not re.fullmatch('[0-9a-f]{64}',body['receipt']) or type(body['exact']) is not bool:
                return row
            out.update(receipt=body['receipt'],exact=body['exact'])
        elif now-at > 120:
            return dict(row, observed=at, state='stale')
        return dict(row, **out, state=state)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
        return row
