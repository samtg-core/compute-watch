#!/usr/bin/env python3
"""Low-cost, read-only macOS evidence ring. No inference, signals or remediation.

Power fields are raw IORegistry readings, NOT wall-power measurements. Five-second
polls cannot capture electrical transients. LaunchAgent lifetime is user-domain
lifetime, not a guarantee of pre-login boot coverage.
"""
import argparse
import datetime
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import plistlib
import re
import subprocess
import time

POWER_KEYS = ('ExternalConnected', 'ExternalChargeCapable', 'IsCharging',
              'Voltage', 'Amperage', 'InstantAmperage', 'Temperature',
              'CurrentCapacity', 'MaxCapacity', 'FullyCharged', 'BatteryInstalled')
ADAPTER_KEYS = ('Watts', 'Voltage', 'Current')


def power_fields(blob):
    rows = plistlib.loads(blob)
    if not rows:
        return {'available': False}
    row = rows[0]
    result = {key: row[key] for key in POWER_KEYS if key in row}
    adapter = row.get('AdapterDetails') or {}
    result['adapter_reported'] = {key: adapter[key] for key in ADAPTER_KEYS if key in adapter}
    return result


def run(args, limit=16000):
    try:
        p = subprocess.run(args, capture_output=True, timeout=3)
        if p.returncode:
            return {'error': 'exit', 'exit_code': p.returncode}
        return {'text': p.stdout.decode(errors='replace')[:limit]}
    except (OSError, subprocess.TimeoutExpired) as e:
        return {'error': type(e).__name__}


def read_power():
    try:
        p = subprocess.run(['/usr/sbin/ioreg', '-r', '-c', 'AppleSmartBattery', '-a'],
                           capture_output=True, timeout=3)
        if p.returncode:
            return {'error': 'exit', 'exit_code': p.returncode}
        return power_fields(p.stdout)
    except (OSError, ValueError, plistlib.InvalidFileException, subprocess.TimeoutExpired) as e:
        return {'error': type(e).__name__}


def processes(text):
    rows = []
    for line in text.splitlines():
        parts = line.strip().split(None, 3)
        if len(parts) != 4:
            continue
        try:
            rows.append({'pid': int(parts[0]), 'rss_kib': int(parts[1]),
                         'cpu_pct': float(parts[2]),
                         'executable': os.path.basename(parts[3])})
        except ValueError:
            continue
    top = sorted(rows, key=lambda x: x['rss_kib'], reverse=True)[:12]
    work = [x for x in rows if any(s in x['executable'].lower()
            for s in ('unity', 'runner.worker', 'runner.listener', 'ollama',
                      'llama', 'colima', 'qemu', 'virtualmachine', 'kernel_task',
                      'windowserver', 'watchdogd', 'thermalmonitord'))]
    return {'top_rss': top, 'workload_processes': work[:60]}


def panic_summary(text):
    """Allowlisted findings only; never persist full crash reports/process dumps."""
    decoder = json.JSONDecoder()
    rest, fields = text, {}
    while rest.strip():
        try:
            row, end = decoder.raw_decode(rest.lstrip())
        except ValueError:
            break
        rest = rest.lstrip()[end:]
        if not isinstance(row, dict):
            continue
        for key in ('timestamp', 'bug_type', 'os_version', 'date'):
            if key in row:
                fields[key] = str(row[key])[:150]
        panic = row.get('panicString', '')
        if isinstance(panic, str) and panic:
            fields['reason'] = panic.splitlines()[0][:500]
            for prefix, key in [('Compressor Info:', 'compressor'),
                                ('Boot session UUID:', 'panic_boot_id')]:
                line = next((x for x in panic.splitlines() if x.startswith(prefix)), None)
                if line:
                    fields[key] = line[:500]
            match = re.search(r'Calendar:\s+0x([0-9a-fA-F]+)', panic)
            if match:
                fields['internal_calendar_utc'] = datetime.datetime.fromtimestamp(
                    int(match.group(1), 16), datetime.timezone.utc).isoformat()
    return fields


def recent_panics():
    try:
        directory = Path('/Library/Logs/DiagnosticReports')
        files = sorted((p for p in directory.iterdir() if p.suffix == '.panic'),
                       key=lambda p: p.stat().st_mtime, reverse=True)[:3]
        rows = []
        for p in files:
            with p.open(errors='replace') as stream:
                text = stream.read(5*1024*1024)
            rows.append({'file': p.name, 'mtime': p.stat().st_mtime,
                         'summary': panic_summary(text)})
        return {'reports': rows}
    except (OSError, ValueError) as e:
        return {'error': type(e).__name__}


def host_snapshot():
    ps = run(['/bin/ps', '-axo', 'pid=,rss=,%cpu=,comm='], limit=500000)
    return {
        'vm_stat': run(['/usr/bin/vm_stat']),
        'memory_pressure_level': run(['/usr/sbin/sysctl', '-n',
                                     'kern.memorystatus_vm_pressure_level']),
        'swap': run(['/usr/sbin/sysctl', 'vm.swapusage']),
        'thermal': run(['/usr/bin/pmset', '-g', 'therm']),
        'battery_summary': run(['/usr/bin/pmset', '-g', 'batt']),
        'processes': processes(ps['text']) if 'text' in ps else ps,
        'load_average': os.getloadavg(),
        'disk_available_bytes': os.statvfs(str(Path.home())).f_bavail * os.statvfs(str(Path.home())).f_frsize,
    }


def make_logger(directory):
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    logger = logging.getLogger('slice-evidence')
    logger.setLevel(logging.INFO)
    handler = RotatingFileHandler(directory / 'host.jsonl', maxBytes=4*1024*1024,
                                 backupCount=8, encoding='utf-8')
    handler.setFormatter(logging.Formatter('%(message)s'))
    logger.addHandler(handler)
    return logger, handler


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, required=True)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (args.directory / 'owner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        logger, handler = make_logger(args.directory)
        boot = run(['/usr/sbin/sysctl', 'kern.boottime'])
        boot_id = run(['/usr/sbin/sysctl', '-n', 'kern.bootsessionuuid'])
        def emit(kind, **fields):
            logger.info(json.dumps({'schema': 1, 'kind': kind,
                'utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                'monotonic': time.monotonic(), 'boot': boot, 'boot_id': boot_id,
                **fields}, separators=(',', ':')))
            handler.flush()
            os.fsync(handler.stream.fileno())
        emit('monitor_start', pid=os.getpid(), power_interval_s=5, host_interval_s=30,
             max_log_bytes=9*4*1024*1024,
             limits='Not wall draw; not sub-second electrical capture; crash reports only if readable')
        previous = None
        next_host = 0
        next_panics = 0
        previous_panics = None
        while True:
            start = time.monotonic()
            try:
                power = read_power()
                state = {k: power.get(k) for k in ('ExternalConnected', 'ExternalChargeCapable',
                                                  'IsCharging', 'error')}
                emit('power_sample', power=power)
                if previous is not None and state != previous:
                    emit('power_state_change', previous=previous, current=state)
                previous = state
                if start >= next_host:
                    emit('host_sample', **host_snapshot())
                    next_host = start + 30
                if start >= next_panics:
                    panics = recent_panics()
                    if panics != previous_panics:
                        emit('panic_inventory', **panics)
                    previous_panics = panics
                    next_panics = start + 300
            except Exception as e:
                emit('sample_error', error=type(e).__name__)
            if args.once:
                break
            time.sleep(max(.1, 5-(time.monotonic()-start)))


if __name__ == '__main__':
    main()

