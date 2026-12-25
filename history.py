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
        CREATE TABLE IF NOT EXISTS resource_ticks (
            resource_id TEXT NOT NULL, minute INTEGER NOT NULL, PRIMARY KEY(resource_id, minute)) WITHOUT ROWID;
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
    if row.get('kind') == 'resource.stats':
        put_tick(db, meta.get('resource_id'), row['at'])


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
    offset = old['offset'] if old and same_archive(old, stat) else 0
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


def same_archive(old, stat):
    """Whether an import row still names this file. The inode identifies it. The
    device number does not: macOS can give the same volume a new one at each
    boot, and comparing it stopped every import after a restart of the host."""
    return old['inode'] == stat.st_ino and old['offset'] <= stat.st_size


def import_archives(db, paths, on_batch=None):
    """Commit resumable complete-line batches; leave raw evidence untouched."""
    for path in paths:
        if not path.exists():
            continue
        stat = path.stat()
        old = db.execute('SELECT * FROM imports WHERE path=?', (str(path),)).fetchone()
        offset = old['offset'] if old else 0
        if old and not same_archive(old, stat):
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


# Utilisation over time, from what is already retained: lease events give what
# was reserved and by whom, and the registry's resource.stats ticks say when a
# host was reporting at all. A tick carries no numbers in this archive, so the
# view shows reserved memory, not measured use. A minute with no tick from any
# resource is a minute the plane stream was not read: unknown, never idle.
def put_tick(db, resource, at):
    if isinstance(resource, str) and resource and type(at) in (int, float) and math.isfinite(at):
        db.execute('INSERT OR IGNORE INTO resource_ticks VALUES(?,?)', (resource, int(at // 60)))


def fold_tick_archive(db, path, on_batch=None):
    """Record ticks imported before the tick table existed. Resumable and idempotent."""
    if not path.exists():
        return
    marker = 'tick-fold:' + str(path)
    stat = path.stat()
    old = db.execute('SELECT * FROM imports WHERE path=?', (marker,)).fetchone()
    offset = old['offset'] if old and same_archive(old, stat) else 0
    with path.open('rb') as stream:
        stream.seek(offset)
        pending = 0
        while stream.tell() < stat.st_size:
            raw = stream.readline()
            if not raw.endswith(b'\n'):
                break
            if b'resource.stats' in raw:
                row = archived(json.loads(raw))
                if row and row['kind'] == 'resource.stats':
                    put_tick(db, dimensions(row['metadata']).get('resource_id'), row['at'])
                    pending += 1
            offset = stream.tell()
            if pending >= 2000:
                db.execute('INSERT OR REPLACE INTO imports VALUES(?,?,?,?)',
                           (marker, stat.st_dev, stat.st_ino, offset))
                db.commit(); pending = 0
                if on_batch:
                    on_batch()
    db.execute('INSERT OR REPLACE INTO imports VALUES(?,?,?,?)', (marker, stat.st_dev, stat.st_ino, offset))
    db.commit()


UNSEEN_LEASE_SECONDS = 6 * 3600


def lease_spans(db, end, active=()):
    """One span per lease from its own events up to `end`. A lease with no end
    observed is held only as far as its last event, unless the registry lists
    it as active now (`active`); after that its state is unknown."""
    active = set(active)
    leases, order, blocks = {}, [], {}
    for e in db.execute('SELECT * FROM lease_events WHERE at<=? ORDER BY at, id', (end,)):
        ident = e['lease_id']
        span = leases.get(ident)
        if span is None:
            span = leases[ident] = {'lease_id': ident, 'resource_id': None, 'service_id': None,
                                    'holder': None, 'model': None, 'memory_mb': None, 'queued': None,
                                    'start': None, 'end': None, 'seen': e['at'], 'state': 'queued'}
            order.append(ident)
        for key in ('resource_id', 'service_id', 'holder', 'model'):
            if span[key] is None and e[key] is not None:
                span[key] = e[key]
        if e['memory_mb'] is not None:
            span['memory_mb'] = e['memory_mb']
        span['seen'] = max(span['seen'], e['at'])
        kind = e['kind']
        if kind == 'lease.queued' and span['queued'] is None:
            span['queued'] = e['at']
        elif kind in ('lease.granted', 'lease.rolled_over') and span['start'] is None:
            span['start'] = e['at']; span['end'] = None; span['state'] = 'held'
            if kind == 'lease.rolled_over':
                # The replacement takes over from the lease before it in the row.
                previous = leases.get(blocks.get(e['block']))
                if previous and previous is not span and previous['start'] is not None and previous['end'] is None:
                    previous['end'] = e['at']; previous['state'] = 'rolled over'
        elif kind in LEASE_ENDS and span['end'] is None:
            span['end'] = e['at']; span['state'] = LEASE_ENDS[kind]
        if span['start'] is not None:
            blocks[e['block']] = ident
    for span in leases.values():
        span['open'] = span['end'] is None and span['lease_id'] in active
    return [leases[i] for i in order]


def utilisation(db, *, start, end, buckets=120, active=(), now=None):
    now = time.time() if now is None else now
    if not all(type(x) in (int, float) and math.isfinite(x) for x in (start, end)) or start >= end:
        raise ValueError('Invalid time range')
    if type(buckets) is not int or not 1 <= buckets <= 720:
        raise ValueError('buckets must be 1..720')
    if end - start > 40 * 86400:
        raise ValueError('range must be 40 days or less')
    width = max(60.0, (end - start) / buckets)
    count = int(math.ceil((end - start) / width))
    edge = min(end, now)

    def overlap(a, b, index):
        low = start + index * width
        return max(0.0, min(b, low + width, edge) - max(a, low))

    resources = {}
    def track(resource):
        return resources.setdefault(resource, {
            'resource_id': resource, 'spans': [],
            'reserved': [0.0] * count, 'unknown': [0.0] * count, 'waiting': [0] * count,
            'services': {}, 'reporting': [0] * count})

    for span in lease_spans(db, end, active):
        resource = span['resource_id']
        if not resource:
            continue
        held_from = span['start']
        held_to = span['end'] if span['end'] is not None else (edge if span['open'] else span['seen'])
        # A lease the registry no longer lists ended at a time this viewer did not
        # see. A lease can't outlive its last renewal for long, so the unknown
        # stretch is bounded; it is never drawn as held or as free.
        unknown_to = (min(edge, span['seen'] + UNSEEN_LEASE_SECONDS)
                      if span['end'] is None and not span['open'] and held_from is not None else None)
        waited_to = held_from if held_from is not None else (span['end'] if span['end'] is not None else span['seen'])
        if max(held_to or 0, unknown_to or 0, waited_to or 0) < start:
            continue
        row = track(resource)
        memory = span['memory_mb'] or 0
        name = span['service_id'] or span['holder'] or 'unattributed'
        first = lambda t: max(0, min(count - 1, int((t - start) // width)))
        if held_from is not None and held_to > start and held_from < edge:
            per = row['services'].setdefault(name, [0.0] * count)
            for i in range(first(held_from), first(held_to) + 1):
                share = overlap(held_from, held_to, i) / width
                row['reserved'][i] += memory * share; per[i] += memory * share
            if unknown_to and unknown_to > max(held_to, start):
                for i in range(first(held_to), first(unknown_to) + 1):
                    row['unknown'][i] += memory * overlap(held_to, unknown_to, i) / width
        if span['queued'] is not None and waited_to > start and span['queued'] < edge:
            for i in range(first(span['queued']), first(min(waited_to, edge)) + 1):
                if overlap(span['queued'], waited_to, i) > 0:
                    row['waiting'][i] += 1
        row['spans'].append({**{k: span[k] for k in ('lease_id', 'service_id', 'holder', 'model', 'memory_mb',
                                                       'queued', 'start', 'end', 'seen', 'state', 'open')}})
    first_minute, last_minute = int(start // 60), int(edge // 60)
    plane = [0] * count
    for resource, minute in db.execute(
            'SELECT resource_id, minute FROM resource_ticks WHERE minute>=? AND minute<=?',
            (first_minute, last_minute)):
        i = int((minute * 60 - start) // width)
        if 0 <= i < count:
            plane[i] += 1
            track(resource)['reporting'][i] += 1
    minutes = [max(1, round(overlap(start, edge, i) / 60)) for i in range(count)]
    ticks = db.execute('SELECT min(minute), max(minute) FROM resource_ticks').fetchone()
    for row in resources.values():
        row['reserved'] = [round(v, 1) for v in row['reserved']]
        row['unknown'] = [round(v, 1) for v in row['unknown']]
        row['services'] = {k: [round(v, 1) for v in vals] for k, vals in sorted(row['services'].items())}
        # Share of each bucket's minutes with a tick from this host, 0..1.
        row['reporting'] = [round(min(1.0, row['reporting'][i] / minutes[i]), 2) for i in range(count)]
        row['spans'].sort(key=lambda s: (s['start'] if s['start'] is not None else s['queued'] or 0, s['lease_id']))
        row['spans_omitted'] = max(0, len(row['spans']) - 1500)
        row['spans'] = row['spans'][-1500:]
    return {'range': {'start': start, 'end': end, 'bucket_seconds': width, 'buckets': count, 'now': now},
            # False where no tick from any resource was read: the plane stream was not observed.
            'observed': [bool(v) for v in plane],
            'future': [start + i * width >= edge for i in range(count)],
            'tick_coverage': {'first': ticks[0] * 60 if ticks[0] is not None else None,
                              'last': ticks[1] * 60 + 60 if ticks[1] is not None else None},
            'resources': sorted(resources.values(), key=lambda r: r['resource_id']),
            'note': 'Reserved memory from lease events, not measured use. Unobserved time is unknown, not idle.'}
