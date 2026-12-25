"""Project published eval scores and observed runtime metadata into a private view."""
import provider_controls
import datetime
import hashlib
import json
import re
import subprocess
from pathlib import Path


def last_sample(path):
    with Path(path).open('rb') as stream:
        size = stream.seek(0, 2)
        stream.seek(max(0, size - 262144))
        lines = stream.read().split(b'\n')
    # Writers append one newline-terminated sample. Discard an incomplete tail.
    return json.loads(lines[-2])


def published(directory):
    directory = Path(directory)
    pointer = json.loads((directory / 'published-ledger.json').read_bytes())
    name = pointer['path']
    if Path(name).name != name:
        raise ValueError('invalid ledger pointer')
    ledger = directory / name
    data = ledger.read_bytes()
    receipt = json.loads(ledger.with_suffix('.upload.json').read_bytes())
    if receipt['id'] != pointer['file'] or hashlib.sha256(data).hexdigest() != receipt['sha256']:
        raise ValueError('ledger receipt mismatch')
    return json.loads(data), receipt['id']


def controllers():
    output = subprocess.check_output(['ps', '-axo', 'command='], text=True, timeout=2)
    return [line.strip() for line in output.splitlines()
            if re.match(r'^\s*\S*/(?:Python|python[\d.]*)\s', line)]


def call_progress(sample_path, now):
    try:
        row = json.loads(Path(str(sample_path) + '.progress.json').read_bytes())
        if -5 <= now - row['at'] <= 90 and isinstance(row['calls'], dict):
            return row['calls']
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return {}


def project(config, now, processes):
    cases = Path(config['cases']).read_text().split()
    ids = {config['attempt'].format(case=case.lower()): case for case in cases}
    row = dict(label=config['label'], host=config['host'], scores=None, total=len(cases),
               parked=bool(config.get('hold') and Path(config['hold']).is_file()),
               controller=None, executions=None, observed=None)
    if processes is not None:
        row['controller'] = any(re.search(config['controller'], line) for line in processes)
    try:
        scores = {}
        ledger, file_id = published(config['ledger'])
        models = set()
        for entry in ledger['scored_attempts']:
            case = ids.get(entry['attempt'])
            if case:
                if case in scores or type(entry['passed']) is not bool:
                    raise ValueError('ambiguous score')
                scores[case] = entry['passed']
                models.add(entry['model']['name'])
        row.update(scores=scores, models=sorted(models), ledger=file_id,
                   scored_at=ledger['observed_at'])
    except (OSError, ValueError, TypeError, KeyError):
        pass
    try:
        sample = last_sample(config['sample'])
        stamp = datetime.datetime.fromisoformat(sample.get('ended') or sample['observed_at']).timestamp()
        row['observed'] = stamp
        # The sampler can append between snapshot creation and this read.
        if not -5 <= now - stamp <= config.get('fresh_seconds', 120):
            return row
        host = sample['hosts'][config['host']] if 'hosts' in sample else sample
        if host.get('observation_error') or not isinstance(host.get('executions'), list):
            return row
        live = []
        progress = call_progress(config['sample'], now)
        for execution in host['executions']:
            attempt = execution['owner'].removeprefix('hermes-')
            case = ids.get(attempt)
            if attempt == config.get('qualification_attempt'):
                case = 'E0 readiness'
            if case:
                state = execution['state']
                detail = dict(case=case, state=state if state in ('running','queued','uncertain') else 'unknown')
                current = progress.get(execution.get('id'))
                if isinstance(current, dict) and current.get('state') == state:
                    for key in ('completed_calls', 'events', 'elapsed_seconds', 'started_at'):
                        if type(current.get(key)) is int and current[key] >= 0:
                            detail[key] = current[key]
                live.append(detail)
        row['executions'] = live
    except (IndexError, KeyError, TypeError, OSError, ValueError):
        pass
    return row


def short_benchmark(config):
    row = dict(label=config['label'], host=config['host'],
               run_type='short-benchmark', measurements=None)
    try:
        report, file_id = published(config['ledger'])
        if report['schema'] != 'hermes-short-benchmark/1' or report['host'] != config['host']:
            raise ValueError('Mismatched short benchmark')
        measurements = []
        for trial in report['trials']:
            for arm, result in trial['result']['arms'].items():
                usage = result['usage']
                measurements.append(dict(
                    arm=arm, repetition=trial.get('repetition', 1),
                    cache_budget=trial.get('cache_budget', report.get('cache_budget')),
                    input_tokens=usage['prompt_tokens'],
                    restored_tokens=usage['prompt_tokens_details']['cached_tokens'],
                    prefill_seconds=usage['prompt_eval_duration'],
                    wall_seconds=result['elapsed'], exact=result['exact'],
                    correct_rows=result['correct_rows'],
                    lease_state=trial['lease']['status']))
        row.update(measurements=measurements, ledger=file_id, model=report['model'],
                   repetitions=report['repetitions_per_prefix'])
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return row


def qualification(config):
    row = dict(label=config['label'], host=config['host'],
               run_type='qualification', result=None)
    try:
        report, file_id = published(config['ledger'])
        if report['schema'] != 'hermes-qualification-evidence/1' or report['host'] != config['host']:
            raise ValueError('Mismatched qualification')
        row.update(result=dict(classification=report['classification'],
                               provider=report['provider'],
                               host_macos=report['host_macos'],
                               minimum_macos=report['executable_minimum_macos'],
                               lease_state=report['lease']['status']),
                   ledger=file_id)
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return row


def snapshot(state, now):
    path = state / 'eval-lanes.json'
    if not path.exists():
        return dict(lanes=[], at=now)
    configs = json.loads(path.read_text())
    try:
        processes = controllers()
    except (OSError, subprocess.SubprocessError):
        processes = None
    rows = []
    for config in configs:
        if config.get('run_type') == 'provider-control':
            rows.append(provider_controls.project(config, now))
        elif config.get('run_type') == 'short-benchmark':
            rows.append(short_benchmark(config))
        elif config.get('run_type') == 'qualification':
            rows.append(qualification(config))
        elif 'cases' in config:
            rows.append(project(config, now, processes))
        else:
            rows.append(dict(label=config['label'], host=config['host'], planned=True,
                             parked=Path(config['hold']).is_file()))
    return dict(lanes=rows, at=now)
