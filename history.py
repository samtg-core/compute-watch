"""Private, indexed metadata history. No payloads, scheduling or remediation."""
import json
import math
import re
import sqlite3
import time

IDENTIFIERS = ('service_id', 'resource_id', 'lease_id', 'job_id', 'execution_id',
               'grant_id', 'requester_id', 'work_session_id', 'state', 'event_type',
               'output_file_id', 'batch_id')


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
    ''')
    return db


def put(db, row):
    meta = dimensions(row.get('metadata', {}))
    db.execute('INSERT OR REPLACE INTO history VALUES(?,?,?,?,?,?,?,?,?,?,?)', (
        row['id'], row['lane'], row['at'], row['title'], row['detail'], row.get('ref'),
        row.get('thread_id'), row.get('actor'), meta.get('service_id'),
        row.get('kind', 'event'), json.dumps(meta)))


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
        service = meta.get('service_id') or 'Unattributed service'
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


# Capacity ticks: the queue's per-poll capacity rows and the registry's
# resource.stats samples. Retained, and behind the views; hidden from the feed
# unless asked for.
CAPACITY_KINDS = ('capacity', 'resource.stats')


def query(db, *, start=0, end=None, limit=300, before=None, service=None,
          actor=None, thread=None, resource=None, capacity=False, heartbeats=False, archive_count=True, match_counts=True):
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
