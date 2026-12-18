"""Register a commissioned eval lane in the private viewer state."""
import argparse
import fcntl
import json
from pathlib import Path
from tempfile import NamedTemporaryFile


def register(state, lane):
    reported = lane.get('run_type') in ('short-benchmark', 'qualification', 'provider-control')
    required = ('label', 'host', 'ledger', 'benchmark_id') if reported else (
        'label', 'host', 'attempt', 'cases', 'ledger', 'sample', 'controller')
    if any(not isinstance(lane.get(key), str) or not lane[key] for key in required):
        raise ValueError('Missing eval lane identity or sources')
    identity = 'benchmark_id' if reported else 'attempt'
    if not reported:
        if lane['attempt'].count('{case}') != 1:
            raise ValueError('Attempt template must contain one {case}')
        if not Path(lane['cases']).read_text().split():
            raise ValueError('Empty case list')
    path = state / 'eval-lanes.json'
    with (state / 'eval-lanes.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        rows = json.loads(path.read_bytes()) if path.exists() else []
        for row in rows:
            if row.get(identity) == lane[identity]:
                if row != lane:
                    raise ValueError('Lane already registered with different sources')
                return
        with NamedTemporaryFile(mode='w', dir=state, delete=False) as tmp:
            json.dump([*rows, lane], tmp, indent=2)
            tmp.write('\n')
        Path(tmp.name).replace(path)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('state', type=Path, help='Private viewer state directory')
    parser.add_argument('manifest', type=Path, help='Deployed series viewer source manifest')
    args = parser.parse_args()
    register(args.state, json.loads(args.manifest.read_bytes()))
