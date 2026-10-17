"""Read-only patchwork viewer. No inference, dispatch, receipts or remediation."""
import datetime as dt
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = Path(os.environ.get('OBSERVATORY_WORKSPACE', str(HERE.parent))).expanduser()
STATE = Path(os.environ.get('OBSERVATORY_STATE', str(HERE / 'state'))).expanduser()
LOCK = threading.RLock()
SOURCES = {}
CURRENT = {}
DB = None
KEY = ''
PUBLIC = os.environ.get('OBSERVATORY_PUBLIC_URL', 'https://compute-watch.samtg.xyz').rstrip('/')
PORT = int(os.environ.get('OBSERVATORY_PORT', '8846'))
OBJECTS = [('tasks', 840), ('tasks', 777), ('tasks', 773), ('tasks', 774), ('tasks', 775), ('tasks', 778), ('tickets', 991), ('tickets', 992), ('docs', 405)]

def stamp(value):
    if isinstance(value, (float, int)):
        return float(value)
    if not value:
        return 0
    try:
        parsed = dt.datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed.replace(tzinfo=parsed.tzinfo or dt.timezone.utc).timestamp()
    except ValueError:
        return 0

def api(path):
    auth = (ROOT / '.samcloud/token.hdr').read_text().strip().split(': ', 1)[1]
    req = Request('https://cloud.samtg.xyz/api/v1/' + path, headers={'Authorization': auth})
    with urlopen(req, timeout=8) as r:
        return json.load(r)

def event(lane, key, when, title, detail, ref=None):
    with LOCK:
        DB.execute('INSERT OR IGNORE INTO events VALUES(?,?,?,?,?,?,?)',
                   (lane + ':' + str(key), lane, stamp(when) or time.time(), time.time(), title, detail, ref))
        DB.execute('DELETE FROM events WHERE seen < ?', (time.time()-86400,))
        DB.execute('DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY seen DESC LIMIT 4000)')
        DB.commit()

def source(name, cadence, fn):
    while True:
        started = time.time()
        try:
            sample = fn()
            with LOCK:
                SOURCES[name] = {'ok': True, 'checked': time.time(), 'sample': sample or time.time(), 'cadence': cadence}
        except Exception as e:
            # Never log HTTP bodies, credentials, prompts or tool results.
            with LOCK:
                prior = SOURCES.get(name, {})
                SOURCES[name] = {**prior, 'ok': False, 'checked': time.time(), 'cadence': cadence, 'error': type(e).__name__}
        time.sleep(max(1, cadence - (time.time()-started)))

def plane():
    # Durable object comments, not ephemeral event-bus history. Fixed scope for v0.
    for kind, ident in OBJECTS:
        row = api(f'{kind}/{ident}')
        created = row.get('created_at')
        if stamp(created) >= time.time()-86400:
            event('plane', f'{kind}/{ident}/created', created,
                  f'{kind[:-1].title()} {ident} created',
                  f'Thread {row.get("thread_id", "—")} · assignee {row.get("assignee") or "—"} · creation is not delivery',
                  f'https://cloud.samtg.xyz/{kind}/{ident}')
        for c in row.get('comments', []):
            cid = c.get('id')
            if cid is None:
                continue
            actor = c.get('author') or c.get('username') or 'actor'
            if isinstance(actor, dict):
                actor = actor.get('username', 'actor')
            when = c.get('created_at') or c.get('timestamp')
            if stamp(when) < time.time()-86400:
                continue
            event('plane', f'{kind}/{ident}/comment/{cid}', when,
                  f'{actor} · {kind[:-1]} {ident}',
                  f'Comment {cid} published · thread {row.get("thread_id", "—")} · content omitted',
                  f'https://cloud.samtg.xyz/{kind}/{ident}')
    return time.time()

def tail(path, limit=512000):
    with path.open('rb') as f:
        f.seek(0, 2)
        size = f.tell()
        f.seek(max(0, size-limit))
        if size > limit:
            f.readline()
        return f.read().decode(errors='replace')

def agents():
    latest = {}
    for line in tail(ROOT / '.samcloud/hermes-error-watch/watch.log').splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('seat') and row.get('observed_at'):
            latest[row['seat']] = row
    if not latest:
        raise RuntimeError('No native observations')
    for seat, row in latest.items():
        seq = row.get('last_event_seq')
        receipt = row.get('last_receipt') or {}
        tool = row.get('last_tool') or {}
        turn = row.get('turn') or {}
        if turn.get('type') == 'message.complete':
            turn_state = 'turn complete' if turn.get('status') == 'complete' else 'turn ended (status unknown)'
            if turn.get('error_code') or turn.get('error'):
                turn_state = 'turn ended with error'
        elif turn.get('type') == 'message.start':
            turn_state = 'turn open (inference state unknown)'
        else:
            turn_state = 'turn state unknown'
        summary = {'seat': seat, 'thread': row.get('key'), 'alive': row.get('alive'),
                   'observed': row['observed_at'], 'progress': row.get('event_file_mtime'),
                   'seq': seq, 'tools': row.get('tools_this_turn'),
                   'receipt': receipt.get('status', 'unknown'), 'tool': tool.get('name'),
                   'turn_state': turn_state,
                   'input': receipt.get('user_row_id')}
        with LOCK:
            CURRENT[seat] = summary
        event('agent', f'{seat}/{row.get("out")}/{seq}/{receipt.get("status")}',
              row.get('event_file_mtime') or row['observed_at'], f'{seat} · {turn_state}',
              f'{row.get("key")} · receipt {receipt.get("status", "unknown")} · input {receipt.get("user_row_id", "—")} · event {seq} · {row.get("tools_this_turn", 0)} tools · latest {tool.get("name", "—")}')
        stale = row.get('last_stale_stream') or {}
        if stamp(stale.get('at')) >= time.time()-86400:
            event('agent', f'{seat}/{row.get("plane")}/stale/{stale["at"]}', stale['at'],
                  f'{seat} · client silence watchdog fired',
                  f'{row.get("key")} · {stale.get("silent_seconds")}s without chunks · '
                  'connection canceled by client; logical job outcome unknown')
    return min(r['observed_at'] for r in latest.values())

def resource():
    row = api('resources/claude-services-slice/gpu-0')
    safe = {k: row.get(k) for k in ('utilisation', 'last_stats', 'status', 'available_memory_mb')}
    safe['leases'] = [{k: lease.get(k) for k in ('id', 'memory_mb', 'granted_at', 'status')} for lease in row.get('leases', [])]
    with LOCK:
        old = CURRENT.get('resource', {})
        CURRENT['resource'] = safe
    old_ids = {x['id']: x for x in old.get('leases', [])}
    new_ids = {x['id']: x for x in safe['leases']}
    for ident, lease in new_ids.items():
        if ident not in old_ids:
            event('model', ident, lease['granted_at'], 'Slice · residency lease observed',
                  f'{ident} · {lease["memory_mb"]} MB reserved · not an inference admission')
    for ident in old_ids.keys()-new_ids.keys():
        event('model', f'{ident}/absent/{int(time.time())}', time.time(), 'Lease no longer in active snapshot',
              f'{ident} · release time/cause not available')
    return stamp(row.get('last_stats'))

def ssh(target, command):
    p = subprocess.run([str(ROOT/'samcloud/bin/sc-ssh'), f'{target} -- {command}'],
                       capture_output=True, timeout=12)
    if p.returncode:
        raise RuntimeError('SSH observation failed')
    return p.stdout.decode(errors='replace')

def host():
    rows = []
    for line in ssh('slice-core', 'tail -n 20 /Users/sam/Library/Logs/samcloud-slice-host/host.jsonl').splitlines():
        try:
            rows.append(json.loads(line))
        except ValueError:
            pass
    samples = [r for r in rows if r.get('kind') == 'host_sample']
    powers = [r for r in rows if r.get('kind') == 'power_sample']
    if not samples:
        raise RuntimeError('No host sample')
    r = samples[-1]
    with LOCK:
        CURRENT['host'] = {'utc': r['utc'], 'pressure': r.get('memory_pressure_level', {}).get('text', '').strip(),
                           'swap': r.get('swap', {}).get('text', '').strip(), 'load': r.get('load_average'),
                           'boot': r.get('boot_id', {}).get('text', '').strip(),
                           'power': powers[-1].get('power', {}) if powers else {}}
    return stamp(r['utc'])

def model_log():
    # Bounded, read-only tail. Only allowlisted operational lines leave the collector.
    text = ssh('claude-services-slice', 'tail -n 1000 /Users/claude-services/var/samcloud-services/logs/server.log')
    for line in text.splitlines():
        match = re.match(r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+) .*?(?:INFO|WARNING|ERROR): (.*)', line)
        if not match:
            continue
        body = match[2]
        title = None
        if body.startswith('Verified caller:'):
            title = 'Gateway · caller verified'
            body = body.split('(')[0].strip()[:120]
        elif body.startswith('Ollama prompt:'):
            title = 'Gateway · prompt submitted (not admission)'
            m = re.search(r'\d[\d,]*\s*tok', body)
            body = m.group(0) if m else 'Prompt size unavailable'
        elif body.startswith('Ollama timings for '):
            title = 'Gateway · response timings'
            body = body[:350].replace('queued ~', 'residual wait estimate ~')
        elif body.startswith('Loading ') and ' into Ollama ' in body:
            match_model = re.match(r'Loading ([A-Za-z0-9_.:/-]{1,160}) into Ollama ', body)
            if match_model:
                title = 'Gateway · model load started'
                body = match_model[1] + ' · request made; residency not confirmed'
        elif body.startswith('Auto-load failed for '):
            match_model = re.match(r'Auto-load failed for ([A-Za-z0-9_.:/-]{1,160}): ', body)
            if match_model:
                title = 'Gateway · model load failed'
                reason = 'timed out' if body[match_model.end():].strip() == 'timed out' else 'error (details omitted)'
                body = match_model[1] + ' · ' + reason + ' · provider/lease state requires reconciliation'
        elif body.startswith('Client disconnected during stream for '):
            match_model = re.fullmatch(r'Client disconnected during stream for ([A-Za-z0-9_.:/-]{1,160})', body)
            if match_model:
                title = 'Gateway · stream disconnected'
                body = match_model[1] + ' · observer disconnected; job outcome not established'
        if not title:
            continue
        when = dt.datetime.strptime(match[1], '%Y-%m-%d %H:%M:%S,%f').replace(tzinfo=ZoneInfo('Australia/Melbourne')).timestamp()
        if when < time.time()-86400:
            continue
        event('model', hashlib.sha256(line.encode()).hexdigest(), when, title, body + ' · unjoined')
    # Transport read freshness, not proof of active work or log progress.
    return time.time()

def snapshot():
    with LOCK:
        # Busy model logs must not evict the quieter publication lane from the view.
        rows = [dict(r) for lane in ('plane', 'agent', 'model')
                for r in DB.execute('SELECT * FROM events WHERE lane=? ORDER BY at DESC LIMIT 240', (lane,))]
        return {'now': time.time(), 'sources': SOURCES.copy(), 'current': CURRENT.copy(),
                'events': sorted(rows, key=lambda r: r['at'], reverse=True)}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send(self, status, body, kind='application/json', cookie=None):
        self.send_response(status)
        self.send_header('Content-Type', kind)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Referrer-Policy', 'no-referrer')
        self.send_header('Content-Security-Policy', "default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        if cookie:
            self.send_header('Set-Cookie', cookie)
        self.end_headers()
        self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

    def allowed(self):
        expected = hmac.new(KEY.encode(), b'viewer-cookie-v1', hashlib.sha256).hexdigest()
        from http.cookies import SimpleCookie
        try:
            cookie = SimpleCookie(self.headers.get('Cookie', '')).get('viewer')
            return cookie is not None and hmac.compare_digest(cookie.value, expected)
        except Exception:
            return False

    def do_POST(self):
        if self.path != '/login':
            return self.send(404, {})
        if self.headers.get('Origin') not in (PUBLIC, f'http://localhost:{PORT}', f'http://127.0.0.1:{PORT}'):
            return self.send(403, {})
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 512:
                return self.send(400, {})
            value = json.loads(self.rfile.read(size)).get('key', '')
            valid = isinstance(value, str) and hmac.compare_digest(value, KEY)
        except (ValueError, TypeError):
            valid = False
        if not valid:
            return self.send(403, {})
        token = hmac.new(KEY.encode(), b'viewer-cookie-v1', hashlib.sha256).hexdigest()
        secure = '; Secure' if self.headers.get('Origin') == PUBLIC else ''
        self.send(200, {'ok': True}, cookie=f'viewer={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age=86400{secure}')

    def do_GET(self):
        if self.path == '/health':
            return self.send(200, {'viewer': 'up', 'note': 'Not a statement about observed systems'})
        if self.path == '/api/state':
            return self.send(200, snapshot()) if self.allowed() else self.send(401, {'error': 'unlock required'})
        files = {'/': ('index.html', 'text/html; charset=utf-8'), '/app.js': ('app.js', 'text/javascript'), '/style.css': ('style.css', 'text/css')}
        if self.path not in files:
            return self.send(404, {})
        name, kind = files[self.path]
        self.send(200, (HERE/name).read_bytes(), kind)

def main():
    global DB, KEY
    os.umask(0o077)
    STATE.mkdir(mode=0o700, exist_ok=True)
    keyfile = STATE/'viewer-key'
    if not keyfile.exists():
        keyfile.write_text(secrets.token_urlsafe(32))
    KEY = keyfile.read_text().strip()
    DB = sqlite3.connect(STATE/'timeline.sqlite', check_same_thread=False)
    DB.row_factory = sqlite3.Row
    DB.execute('CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY,lane TEXT,at REAL,seen REAL,title TEXT,detail TEXT,ref TEXT)')
    enabled = set(os.environ.get('OBSERVATORY_SOURCES', 'plane,agent,resource,host,gateway').split(','))
    for name, cadence, fn in [('plane', 20, plane), ('agent', 5, agents), ('resource', 15, resource), ('host', 30, host), ('gateway', 20, model_log)]:
        if name not in enabled:
            continue
        threading.Thread(target=source, args=(name, cadence, fn), daemon=True).start()
    ThreadingHTTPServer((os.environ.get('OBSERVATORY_BIND', '0.0.0.0'), PORT), Handler).serve_forever()

if __name__ == '__main__':
    main()
