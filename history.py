"""Private, indexed metadata history. No payloads, scheduling or remediation."""
import json
import math
import re
import sqlite3
import time

IDENTIFIERS = ('service_id', 'resource_id', 'lease_id', 'job_id', 'execution_id',
               'grant_id', 'requester_id', 'work_session_id', 'state', 'event_type',
               'output_file_id', 'batch_id', 'previous_id', 'holder', 'model')


def dimensions(value):
    """Never archive arbitrary event dictionaries or auth/prompt/body fields."""
    result = {}
    for key in IDENTIFIERS:
        item = value.get(key)
        if isinstance(item, str) and re.fullmatch(r'[A-Za-z0-9_@./:+ -]{1,180}', item):
            result[key] = item
    for key in ('memory_mb', 'waited_s'):
        item = value.get(key)
        if type(item) in (int, float) and math.isfinite(item) and item >= 0:
            result[key] = item
    if type(value.get('promoted')) is bool:
        result['promoted'] = value['promoted']
    return result


def connect(path):
    db = sqlite3.connect(path, timeout=30, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript('''
        CREATE TABLE IF NOT EXISTS history (
            id TEXT PRIMARY KEY, lane TEXT, at REAL, title TEXT, detail TEXT, ref TEXT,
            thread_id INTEGER, actor TEXT, service_id TEXT, kind TEXT, metadata TEXT);
        CREATE INDEX IF NOT EXISTS history_time ON history(at DESC,id DESC);
        CREATE INDEX IF NOT EXISTS history_service ON history(service_id,at DESC);
        CREATE INDEX IF NOT EXISTS history_resource ON history(json_extract(metadata,'$.resource_id'),at DESC);
        CREATE TABLE IF NOT EXISTS imports (
            path TEXT PRIMARY KEY, device INTEGER, inode INTEGER, offset INTEGER);
        CREATE TABLE IF NOT EXISTS lease_chain (lease_id TEXT PRIMARY KEY, block TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS lease_events (
            id TEXT PRIMARY KEY, block TEXT NOT NULL, kind TEXT, at REAL, lease_id TEXT,
            service_id TEXT, resource_id TEXT, memory_mb REAL, holder TEXT);
        CREATE INDEX IF NOT EXISTS lease_events_block ON lease_events(block, at);
    ''')
    if 'model' not in {row['name'] for row in db.execute('PRAGMA table_info(lease_events)')}:
        db.execute('ALTER TABLE lease_events ADD COLUMN model TEXT')
    return db


def put(db, row):
    meta = dimensions(row.get('metadata', {}))
    db.execute('INSERT OR REPLACE INTO history VALUES(?,?,?,?,?,?,?,?,?,?,?)', (
        row['id'], row['lane'], row['at'], row['title'], row['detail'], row.get('ref'),
        row.get('thread_id'), row.get('actor'), meta.get('service_id'),
        row.get('kind', 'event'), json.dumps(meta)))
    if row.get('kind') in LEASE_KINDS:
        fold_lease(db, row['id'], row['kind'], row['at'], meta)


# A lease reads as one row in the feed: opened by its grant, renewals folded in,
# closed by its own release, expiry or cancellation. The row is rebuilt from the
# lease's own registry events, never from polls or timers. A rollover carries the
# row on to the replacement lease (`previous_id`). The individual events are
# retained and shown on request.
LEASE_KINDS = ('lease.queued', 'lease.granted', 'lease.renewed', 'lease.rolled_over',
               'lease.released', 'lease.cancelled', 'lease.settled', 'lease.expired',
               'lease.wait_expired')
LEASE_ENDS = {'lease.released': 'released', 'lease.cancelled': 'cancelled',
              'lease.settled': 'settled', 'lease.expired': 'expired',
              'lease.wait_expired': 'wait expired'}


def span(seconds):
    seconds = int(round(seconds))
    if seconds < 60:
        return f'{seconds}s'
    if seconds < 3600:
        return f'{seconds // 60}m'
    return f'{seconds // 3600}h{seconds % 3600 // 60:02d}m'


def fold_lease(db, event_id, kind, at, meta):
    lease = meta.get('lease_id')
    if not lease:
        return  # an old event without its lease ID stays an individual row
    found = db.execute('SELECT block FROM lease_chain WHERE lease_id=?', (lease,)).fetchone()
    if found:
        block = found[0]
    else:
        previous = meta.get('previous_id') if kind == 'lease.rolled_over' else None
        prior = previous and db.execute('SELECT block FROM lease_chain WHERE lease_id=?',
                                        (previous,)).fetchone()
        block = prior[0] if prior else 'lease:' + lease
        # The startup archive fold and live writes use separate connections:
        # whichever records the lease first decides its row.
        db.execute('INSERT OR IGNORE INTO lease_chain VALUES(?,?)', (lease, block))
        block = db.execute('SELECT block FROM lease_chain WHERE lease_id=?', (lease,)).fetchone()[0]
    db.execute('INSERT OR REPLACE INTO lease_events VALUES(?,?,?,?,?,?,?,?,?,?)', (
        event_id, block, kind, at, lease, meta.get('service_id'), meta.get('resource_id'),
        meta.get('memory_mb'), meta.get('holder'), meta.get('model')))
    put_lease_block(db, block)


def put_lease_block(db, block):
    events = db.execute('SELECT * FROM lease_events WHERE block=? ORDER BY at, id',
                        (block,)).fetchall()
    first = lambda key: next((e[key] for e in events if e[key] is not None), None)
    last = lambda key: next((e[key] for e in reversed(events) if e[key] is not None), None)
    times = lambda *kinds: [e['at'] for e in events if e['kind'] in kinds]
    service, resource, memory = first('service_id'), first('resource_id'), last('memory_mb')
    holder = first('holder')
    queued, granted = times('lease.queued'), times('lease.granted')
    opened = (granted or times('lease.rolled_over') or [None])[0]
    renewals, rollovers = times('lease.renewed'), times('lease.rolled_over')
    current = events[-1]['lease_id']
    end = None
    for e in events:  # the latest state-changing event decides
        if e['kind'] in LEASE_ENDS:
            end = e
        elif e['kind'] in ('lease.granted', 'lease.rolled_over', 'lease.queued'):
            end = None
    if opened is None:
        title = 'lease queued' + (' → ' + LEASE_ENDS[end['kind']] if end else '')
    else:
        title = 'lease granted' + (' → ' + LEASE_ENDS[end['kind']] if end else '')
    detail = [current, resource, first('model'), f'{memory:g} MB' if memory is not None else None]
    if queued and granted and granted[0] >= queued[0]:
        detail.append('waited ' + span(granted[0] - queued[0]))
    if opened is not None and not granted:
        detail.append('continued from an earlier lease')
    if renewals:
        detail.append(f'renewed ×{len(renewals)}' +
                      (f', last {span(renewals[-1] - opened)} after grant' if opened else ''))
    if len(rollovers) > (0 if granted else 1):
        detail.append(f'rolled over ×{len(rollovers) - (0 if granted else 1)}')
    if end and opened is not None:
        detail.append('held ' + span(end['at'] - opened))
    elif opened is not None:
        detail.append('no end observed')
    detail.append('reserved capacity, not proof of execution')
    db.execute('INSERT OR REPLACE INTO history VALUES(?,?,?,?,?,?,?,?,?,?,?)', (
        block, 'model', opened if opened is not None else events[0]['at'],
        (service or holder or 'Unattributed service') + ' · ' + title,
        ' · '.join(str(x) for x in detail if x), None, None, None, service, 'lease',
        json.dumps(dimensions({'lease_id': current, 'resource_id': resource, 'service_id': service,
                               'holder': holder, 'model': first('model'),
                               'memory_mb': memory, 'event_type': 'lease',
                               'state': LEASE_ENDS[end['kind']] if end else
                                        'granted' if opened is not None else 'queued'}))))


def fold_lease_archive(db, path, on_batch=None):
    """Fold lease events already imported before lease rows existed. Resumable;
    folding is idempotent by event ID, so overlap with live writes is harmless."""
    if not path.exists():
        return
    marker = 'lease-fold:' + str(path)
    stat = path.stat()
    old = db.execute('SELECT * FROM imports WHERE path=?', (marker,)).fetchone()
    offset = old['offset'] if old and (old['device'], old['inode']) == (stat.st_dev, stat.st_ino) else 0
    with path.open('rb') as stream:
        stream.seek(offset)
        pending = 0
        while stream.tell() < stat.st_size:
            raw = stream.readline()
            if not raw.endswith(b'\n'):
                break
            if b'"lease.' in raw:
                row = archived(json.loads(raw))
                if row and row['kind'] in LEASE_KINDS:
                    fold_lease(db, row['id'], row['kind'], row['at'], dimensions(row['metadata']))
                    pending += 1
            offset = stream.tell()
            if pending >= 1000:
                db.execute('INSERT OR REPLACE INTO imports VALUES(?,?,?,?)',
                           (marker, stat.st_dev, stat.st_ino, offset))
                db.commit(); pending = 0
                if on_batch:
                    on_batch()
    db.execute('INSERT OR REPLACE INTO imports VALUES(?,?,?,?)', (marker, stat.st_dev, stat.st_ino, offset))
    db.commit()


def archived(row):
    """Normalize old/new archives without claiming missing historical joins."""
    kind = row.get('kind')
    if kind == 'image_store_event':
        if row.get('event_type') not in ('image_job_observed', 'image_store_snapshot'):
            raise ValueError('unknown image observation kind')
        return dict(id=row['id'], lane='model', at=row['at'], title=row['title'],
                    detail=row['detail'], actor=row.get('actor'), kind=row['event_type'],
                    metadata=dimensions(row['metadata']))
    if kind == 'queue_event':
        e = row['event']; source = row.get('source', 'unknown')[:12]
        meta = dimensions({**e, 'resource_id': e.get('resource_id') or e.get('resource'), 'service_id': row.get('service_id'), 'requester_id': e.get('owner')})
        return dict(id=f'model:queue/{source}/{e["seq"]}', lane='model', at=e['at'],
                    title=f'{e.get("owner") or "Model service"} · {e["kind"]} {e.get("state") or ""}',
                    detail=' · '.join(str(x) for x in (e.get('model'), e.get('state'),
                        'execution '+e['execution_id'] if e.get('execution_id') else None) if x),
                    actor=e.get('owner'), kind=e['kind'], metadata=meta)
    if kind == 'rail_event':
        e = row['event']; seat = row['seat']; thread = row['thread']; typ = e['type']
        return dict(id=f'agent:rail/{seat}/{thread}/{row["file"]}/{row["identity"]}/{row["offset"]}/{typ}',
                    lane='agent', at=e.get('source_at') or row['observed_at'],
                    title=f'{seat}@{thread} · {typ}', detail='Native observation time; not provider admission',
                    thread_id=thread, actor='hermes-'+seat, kind=typ, metadata={})
    if kind == 'plane_event':
        typ = row['event_type']; lease = typ.startswith('lease.')
        meta = dimensions({**row.get('metadata', {}), 'event_type': typ})
        service = meta.get('service_id') or meta.get('holder') or 'Unattributed service'
        return dict(id='plane:registry/'+str(row['cursor']), lane='model' if lease else 'plane',
                    at=row.get('source_at') or row['observed_at'],
                    title=f'{service} · {typ}' if lease else row.get('title') or
                        ' · '.join(x for x in (row.get('actor'), typ, row.get('ref')) if x),
                    detail=row.get('detail') or ('Historical event; omitted IDs cannot be reconstructed'
                           if lease and not meta.get('lease_id') else 'Registry event · content omitted'),
                    ref=row.get('ref'), thread_id=row.get('thread_id'), actor=row.get('actor'),
                    kind=typ, metadata=meta)
    return None


def import_archives(db, paths, on_batch=None):
    """Commit resumable complete-line batches; leave raw evidence untouched."""
    for path in paths:
        if not path.exists():
            continue
        stat = path.stat()
        old = db.execute('SELECT * FROM imports WHERE path=?', (str(path),)).fetchone()
        offset = old['offset'] if old else 0
        if old and (old['device'], old['inode']) != (stat.st_dev, stat.st_ino):
            raise ValueError('Archive identity changed; reconciliation required')
        if offset > stat.st_size:
            raise ValueError('Archive truncated; reconciliation required')
        with path.open('rb') as stream:
            stream.seek(offset)
            pending = 0
            while stream.tell() < stat.st_size:
                raw = stream.readline()
                if not raw.endswith(b'\n'):
                    break
                try:
                    row = archived(json.loads(raw))
                    if row:
                        put(db, row)
                except (KeyError, TypeError, ValueError):
                    # Explicit malformed count rather than silently guessing an event.
                    raise ValueError('Malformed archive record; import stopped') from None
                offset = stream.tell(); pending += 1
                if pending >= 1000:
                    db.execute('INSERT OR REPLACE INTO imports VALUES(?,?,?,?)',
                               (str(path), stat.st_dev, stat.st_ino, offset))
                    db.commit(); pending = 0
                    if on_batch:
                        on_batch()
            db.execute('INSERT OR REPLACE INTO imports VALUES(?,?,?,?)',
                       (str(path), stat.st_dev, stat.st_ino, offset))
            db.commit()


def indexed_values(db, column):
    # Column is one of the two fixed, indexed expressions at the call site.
    return [row[0] for row in db.execute(f"""
        WITH RECURSIVE facet(value) AS (
            SELECT min({column}) FROM history
            UNION ALL
            SELECT (SELECT min({column}) FROM history WHERE {column} > facet.value)
            FROM facet WHERE value IS NOT NULL
        )
        SELECT value FROM facet WHERE value IS NOT NULL ORDER BY value
    """)]


# Capacity ticks: the queue's per-poll capacity rows, the registry's
# resource.stats samples, and the resource poll's reservation observed / absent
# rows (each lease's own events carry its grant and release). Retained, and behind the views; hidden from the feed
# unless asked for.
CAPACITY_KINDS = ('capacity', 'resource.stats', 'resource.observed', 'resource.absent')


def query(db, *, start=0, end=None, limit=300, before=None, service=None,
          actor=None, thread=None, resource=None, capacity=False, heartbeats=False, lease_events=False,
          archive_count=True, match_counts=True):
    end = time.time() if end is None else end
    if not all(type(x) in (int, float) and math.isfinite(x) for x in (start, end)) or start > end:
        raise ValueError('Invalid time range')
    if type(limit) is not int or not 1 <= limit <= 2000:
        raise ValueError('limit must be 1..2000')
    if before is not None and (not isinstance(before,(list,tuple)) or len(before)!=2 or
            type(before[0]) not in (int,float) or not math.isfinite(before[0]) or
            not isinstance(before[1],str) or len(before[1])>1024):
        raise ValueError('Invalid history cursor')
    clauses = ['at>=?', 'at<=?']; values = [start, end]
    if not capacity:
        clauses.append('kind NOT IN (%s)' % ','.join('?' * len(CAPACITY_KINDS)))
        values.extend(CAPACITY_KINDS)
    if not heartbeats:
        clauses.append("kind!='health.reported'")
    if not lease_events:
        # Only events folded into a lease row; one without its lease ID stays.
        clauses.append("NOT (kind IN (%s) AND json_extract(metadata,'$.lease_id') IS NOT NULL)"
                       % ','.join('?' * len(LEASE_KINDS)))
        values.extend(LEASE_KINDS)
    for column, value in (('service_id', service), ('actor', actor)):
        if value:
            clauses.append(column+'=?'); values.append(value)
    if resource:
        clauses.append("json_extract(metadata,'$.resource_id')=?"); values.append(resource)
    if thread is not None:
        clauses.append('(thread_id=? OR thread_id IS NULL)'); values.append(int(thread))
    base = ' AND '.join(clauses)
    counts = None
    if match_counts:
        counts = dict(db.execute('SELECT lane,count(*) FROM history WHERE '+base+' GROUP BY lane', values))
    # Seek to the next distinct value in each facet index. A sequential DISTINCT
    # would revisit millions of entries to recover a handful of names.
    services = indexed_values(db, 'service_id')
    resources = indexed_values(db, "json_extract(metadata,'$.resource_id')")
    if before:
        clauses.append('(at<? OR (at=? AND id<?))'); values.extend([before[0], before[0], before[1]])
    rows = db.execute('SELECT * FROM history WHERE '+' AND '.join(clauses)+
                      ' ORDER BY at DESC,id DESC LIMIT ?', [*values, limit+1]).fetchall()
    more = len(rows) > limit; rows = rows[:limit]
    output = []
    for row in rows:
        item = dict(row); item['metadata'] = json.loads(item['metadata']); output.append(item)
    bounds = db.execute('SELECT (SELECT min(at) FROM history), (SELECT max(at) FROM history)').fetchone()
    indexed_events = db.execute('SELECT count(*) FROM history').fetchone()[0] if archive_count else None
    return {'events': output, 'more': more,
            'next': [rows[-1]['at'], rows[-1]['id']] if rows and more else None,
            'counts': counts, 'services': services, 'resources': resources,
            'coverage': {'first': bounds[0], 'last': bounds[1], 'indexed_events': indexed_events,
                         'note': 'All retained metadata, not all time or complete fleet coverage'},
            'range': {'start': start, 'end': end}}
