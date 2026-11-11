"""Read-only, allowlisted image job metadata; no service import or state writes.

This file is also the self-contained remote reader sent over the existing SSH
route. Filesystem notifications trigger reads; there is no source-file poller.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import select
import stat
import time

STATES = ('queued', 'admitting', 'running', 'publishing', 'complete', 'failed', 'cancelled', 'rejected')
TERMINAL = {'complete', 'failed', 'cancelled', 'rejected'}
FAILURES = {'admission_unknown', 'upload_failed', 'executor_crashed', 'executor_ambiguous',
            'lease_lost', 'missing_lease', 'cancelled', 'invalid_input', 'unclassified'}
FLAGS = ('cancel_requested', 'dispatch_blocked', 'publication_reconciliation_required')
PATTERNS = {'store': r'[a-f0-9]{32}', 'job': r'job-[0-9]{4,}', 'file': r'file-[0-9]{4,}',
            'lease': r'lease[_-][A-Za-z0-9_-]{1,160}', 'batch': r'batch-[a-f0-9]{32}',
            'owner': r'[A-Za-z0-9_.:@/-]{1,160}'}


def identifier(value, kind, optional=False):
    if optional and value is None:
        return None
    if not isinstance(value, str) or not re.fullmatch(PATTERNS[kind], value):
        raise ValueError('invalid metadata identifier')
    return value


def integer(value):
    if type(value) is not int or value < 0:
        raise ValueError('invalid metadata count')
    return value


def number(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError('invalid metadata time')
    return value


def flag(value):
    if type(value) is not bool:
        raise ValueError('invalid metadata flag')
    return value


def project(data, *, wire=False):
    """Same allowlist at the source and viewer boundary; unknown fields drop.

    Source snapshots are observations, not replayed historical lifecycle events.
    Claim references are metadata pointers, not proof of registry charge/status.
    """
    store_id = identifier(data.get('store_id'), 'store')
    if not isinstance(data.get('jobs'), dict):
        raise ValueError('missing job mapping')
    jobs = {}
    for jid, row in data['jobs'].items():
        identifier(jid, 'job')
        if not isinstance(row, dict) or row.get('id') != jid or row.get('state') not in STATES:
            raise ValueError('invalid job metadata')
        meta = row if wire else row.get('meta', {})
        failure = row.get('failure')
        error = meta.get('worker_error_type')
        jobs[jid] = {'id': jid, 'state': row['state'],
            'owner': identifier(row.get('owner') if wire else row.get('requester'), 'owner'),
            'lease_id': identifier(row.get('lease_id'), 'lease', True),
            'output_file_id': identifier(row.get('output_file_id'), 'file', True),
            'attempts': integer(row.get('attempts', 0)),
            'failure': failure if failure in FAILURES or failure is None else 'unclassified',
            'created_at': number(row.get('created_at', 0)), 'updated_at': number(row.get('updated_at', 0)),
            'worker_error_type': error if isinstance(error, str) and re.fullmatch(r'[A-Z][A-Za-z0-9_]{0,79}', error) else None,
            **{key: flag(meta.get(key, False)) for key in FLAGS}}
    debt = {}
    for jid, lid in data.get('debt', {}).items():
        if jid not in jobs or identifier(lid, 'lease') != jobs[jid]['lease_id']:
            raise ValueError('invalid debt binding')
        debt[jid] = lid
    if wire:
        unresolved = sorted({identifier(j, 'job') for j in data.get('unresolved_job_ids', [])})
    else:
        unresolved = sorted({identifier(row['job_id'], 'job')
            for rows in data.get('admission_intents', {}).values() for row in rows
            if not flag(row.get('resolved', False)) and integer(row.get('attempts', 0)) > 0})
    if any(j not in jobs for j in unresolved):
        raise ValueError('unresolved intent has no job')
    schema = data.get('warm_batch_schema')
    if schema is not None and (type(schema) is not int or schema != 1):
        raise ValueError('unsupported batch metadata schema')
    batches = {}
    for bid, row in data.get('warm_batches', {}).items():
        identifier(bid, 'batch')
        if row.get('batch_id') != bid or row.get('state') not in ('holding', 'uncertain', 'cleaned', 'settled'):
            raise ValueError('invalid batch metadata')
        lid = identifier(row['lease_id'], 'lease')
        members = [identifier(jid, 'job') for jid in row['members']]
        if (not 1 <= len(members) <= 10 or len(set(members)) != len(members)
                or any(j not in jobs or jobs[j]['lease_id'] != lid for j in members)):
            raise ValueError('invalid batch member binding')
        batches[bid] = {'batch_id': bid, 'state': row['state'], 'lease_id': lid, 'members': members}
    delivery = {}
    for jid, row in data.get('delivery' if wire else 'completions', {}).items():
        if jid not in jobs:
            raise ValueError('delivery has no job')
        legacy = flag(row.get('legacy_unknown' if wire else 'legacy_delivery_unknown', False))
        pending = flag(row.get('pending', False)) if wire else row.get('ack') is None and not legacy
        delivery[jid] = {'pending': pending, 'legacy_unknown': legacy,
                         'attempts': integer(row.get('attempts', 0))}
    referenced = {j['lease_id'] for j in jobs.values() if j['state'] not in TERMINAL and j['lease_id']}
    referenced.update(debt.values())
    referenced.update(b['lease_id'] for b in batches.values() if b['state'] != 'settled')
    historical = {j['lease_id'] for j in jobs.values() if j['state'] in TERMINAL and j['lease_id']} - referenced
    counts = {state: sum(j['state'] == state for j in jobs.values()) for state in STATES}
    counts.update(total=len(jobs), debt_jobs=len(debt), debt_claim_references=len(set(debt.values())),
        current_claim_references=len(referenced), historical_claim_references=len(historical),
        unresolved_admissions=len(unresolved), publication_reconciliation=sum(
            j['publication_reconciliation_required'] for j in jobs.values()),
        pending_delivery=sum(d['pending'] for d in delivery.values()),
        legacy_delivery_unknown=sum(d['legacy_unknown'] for d in delivery.values()),
        unsettled_batches=sum(b['state'] != 'settled' for b in batches.values()))
    return {'store_id': store_id, 'jobs': jobs, 'debt': debt,
        'unresolved_job_ids': unresolved, 'warm_batch_schema': 1, 'warm_batches': batches,
        'delivery': delivery, 'counts': counts, 'claim_references': sorted(referenced),
        'debt_claim_references': sorted(set(debt.values())), 'historical_claim_references': sorted(historical)}


def revision(projection):
    # Sampler updates advance updated_at without changing lifecycle. Do not
    # invent a job event for each sample, or hash private request contents.
    content = {**projection, 'jobs': {jid: {k: v for k, v in job.items() if k != 'updated_at'}
                                     for jid, job in projection['jobs'].items()}}
    return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def read_snapshot(path, *, max_bytes=64 * 1024 * 1024):
    """Read a coherent regular private file; a race/error is unknown, never zero."""
    path = Path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_mode & 0o077:
            raise PermissionError('private regular source required')
        if before.st_size > max_bytes:
            raise ValueError('source exceeds metadata reader bound')
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            content = stream.read(max_bytes + 1)
        if len(content) > max_bytes:
            raise ValueError('source exceeds metadata reader bound')
        data = json.loads(content)
        after, current = os.fstat(fd), path.stat()
        if ((before.st_ino, before.st_size, before.st_mtime_ns) !=
                (after.st_ino, after.st_size, after.st_mtime_ns)
                or (after.st_dev, after.st_ino) != (current.st_dev, current.st_ino)):
            raise RuntimeError('source changed during observation')
        value = project(data)
        return {'kind': 'image_store_snapshot', 'schema': 1, 'observed_at': time.time(),
                'snapshot_id': revision(value), **value}
    finally:
        os.close(fd)


class StoreWatch:
    """Watch the parent directory so atomic replacement never strands a file fd."""
    def __init__(self, path):
        if not hasattr(select, 'kqueue'):
            raise RuntimeError('image source requires macOS/BSD kqueue; no polling fallback')
        self.fd = os.open(str(Path(path).parent), os.O_RDONLY | os.O_NOFOLLOW)
        if os.fstat(self.fd).st_mode & 0o077:
            os.close(self.fd)
            raise PermissionError('private source directory required')
        self.queue = select.kqueue()
        self.queue.control([select.kevent(self.fd, filter=select.KQ_FILTER_VNODE,
            flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
            fflags=select.KQ_NOTE_WRITE | select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME)], 0, 0)

    def wait(self, seconds):
        events = self.queue.control(None, 1, seconds)
        if any(e.fflags & (select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME) for e in events):
            raise RuntimeError('source directory replaced')
        return bool(events)

    def close(self):
        self.queue.close()
        os.close(self.fd)


def stream(path, *, until=None, emit=None):
    emit = emit or (lambda row: print(json.dumps(row), flush=True))
    watch = StoreWatch(path)  # Arm before the coherent baseline read.
    available, prior, ready, error_type = False, None, True, None
    last_emit = time.monotonic()
    try:
        while until is None or time.time() < until:
            if ready:
                try:
                    row = read_snapshot(path)
                    available, error_type = True, None
                    if row['snapshot_id'] != prior:
                        emit(row)
                        prior, last_emit = row['snapshot_id'], time.monotonic()
                except Exception as exc:
                    available = False
                    if type(exc).__name__ != error_type:
                        error_type = type(exc).__name__
                        emit({'kind': 'image_store_unavailable', 'observed_at': time.time(),
                              'error_type': error_type})
                        last_emit = time.monotonic()
            if time.monotonic() - last_emit >= 30:
                emit({'kind': 'image_store_heartbeat', 'observed_at': time.time(),
                      'available': available, 'error_type': error_type})
                last_emit = time.monotonic()
            remaining = 30 - (time.monotonic() - last_emit)
            if until is not None:
                remaining = min(remaining, max(0, until - time.time()))
            ready = watch.wait(max(0, remaining))
    finally:
        watch.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--store', type=Path, required=True)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--until', type=float)
    args = parser.parse_args()
    try:
        if args.once:
            print(json.dumps(read_snapshot(args.store)))
        else:
            stream(args.store, until=args.until)
        return 0
    except Exception as exc:
        print(json.dumps({'kind': 'image_store_unavailable', 'observed_at': time.time(),
                          'error_type': type(exc).__name__}), flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
