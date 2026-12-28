"""Read-only patchwork viewer. No inference, dispatch, receipts or remediation."""
import datetime as dt
from contextlib import closing, contextmanager
import atexit
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import signal
import sqlite3
import subprocess
import threading
import time
import zlib
import sys
from urllib.parse import urlsplit, parse_qs
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import history as history_store
import image_store
import eval_watch
import attention
import model_service_reader
ROOT = Path(os.environ.get('OBSERVATORY_WORKSPACE', str(HERE.parent))).expanduser()
STATE = Path(os.environ.get('OBSERVATORY_STATE', str(HERE / 'state'))).expanduser()
CONFIG_PATH = Path(os.environ.get('OBSERVATORY_CONFIG', str(Path.home()/'.config/samcloud/compute-watch.json'))).expanduser()
CONFIG = json.loads(CONFIG_PATH.read_text()) if CONFIG_PATH.exists() else {}
API_BASE = os.environ.get('SAMCLOUD_API', CONFIG.get('api', '')).rstrip('/')
PLANE_URL = API_BASE.removesuffix('/api/v1')
LOCK = threading.RLock()
CHANGED = threading.Condition(LOCK)
REVISION = 0
SOURCES = {}
CURRENT = {}
DB = None
HISTORY_DB = None
HISTORY_LOCK = threading.RLock()
HISTORY_REVISION = 0
KEY = ''
STREAM_PROCESSES = set()
PUBLIC = os.environ.get('OBSERVATORY_PUBLIC_URL', CONFIG.get('public_url','http://localhost:8846')).rstrip('/')
PORT = int(os.environ.get('OBSERVATORY_PORT', '8846'))
OBJECTS = [tuple(x) for x in CONFIG.get('objects',[])]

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
    if not API_BASE:
        raise ValueError('Configure the registry API URL')
    auth = Path(CONFIG.get('auth_header',str(ROOT/'.samcloud/token.hdr'))).expanduser().read_text().strip().split(': ',1)[1]
    req = Request(API_BASE+'/' + path, headers={'Authorization': auth})
    with urlopen(req, timeout=8) as r:
        return json.load(r)

def event(lane, key, when, title, detail, ref=None, *, thread=None, actor=None,
          metadata=None, kind='event', event_id=None):
    global REVISION, HISTORY_REVISION
    ident = event_id or lane + ':' + str(key)
    if HISTORY_DB is not None:
        with HISTORY_LOCK:
            history_store.put(HISTORY_DB, dict(id=ident, lane=lane,
                at=stamp(when) or time.time(), title=title, detail=detail, ref=ref,
                thread_id=thread, actor=actor, metadata=metadata or {}, kind=kind))
            HISTORY_DB.commit()
            if kind not in history_store.CAPACITY_KINDS:
                HISTORY_REVISION += 1
    if lane == 'model' and (stamp(when) or time.time()) < time.time()-86400:
        # A compute event replayed from a backlog is history, not a live card.
        # Left in, a catch-up fills the bounded table and pushes current rows out.
        return
    with LOCK:
        inserted=DB.execute('INSERT OR IGNORE INTO events VALUES(?,?,?,?,?,?,?)',
                   (ident, lane, stamp(when) or time.time(), time.time(), title, detail, ref))
        if thread is not None or actor is not None:
            DB.execute('INSERT OR REPLACE INTO event_dimensions VALUES(?,?,?)',
                       (ident,thread,actor))
        DB.execute('DELETE FROM events WHERE seen < ?', (time.time()-86400,))
        DB.execute('DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY seen DESC LIMIT 4000)')
        DB.execute('DELETE FROM event_dimensions WHERE event_id NOT IN (SELECT id FROM events)')
        DB.commit()
        if inserted.rowcount:
            REVISION += 1
            CHANGED.notify_all()

def changed():
    global REVISION
    with CHANGED:
        REVISION += 1
        CHANGED.notify_all()

def save_projection(key):
    DB.execute('INSERT OR REPLACE INTO state_projection VALUES(?,?)',(key,json.dumps(CURRENT[key])))

# A model journal writes several events a second, most of them capacity ticks.
# Saving the queue projection and the cursor on every one of them made the
# viewer read slower than the journals write, so its queue lanes fell days
# behind. They are saved together on a short timer instead. A restart replays
# at most that interval, and replay is idempotent by (source, seq).
QUEUE_CHECKPOINT_SECONDS = 1.0
QUEUE_FINISHED_KEPT = 200  # finished calls kept per source in the live map
QUEUE_LIVE_STATES = ('queued', 'running', 'uncertain')
PENDING_QUEUE_CURSORS = {}

def checkpoint_queues():
    """Save the queue projection and every pending journal cursor in one commit."""
    with LOCK:
        if not PENDING_QUEUE_CURSORS:
            return 0
        pending = dict(PENDING_QUEUE_CURSORS); PENDING_QUEUE_CURSORS.clear()
        try:
            if 'queues' in CURRENT:
                save_projection('queues')
            for identity, seq in pending.items():
                DB.execute('INSERT OR REPLACE INTO stream_cursors VALUES(?,?)', (identity, seq))
            DB.commit()
        except sqlite3.Error:
            DB.rollback()
            # Nothing was saved: the cursors stay pending for the next attempt.
            for identity, seq in pending.items():
                PENDING_QUEUE_CURSORS[identity] = max(seq, PENDING_QUEUE_CURSORS.get(identity, 0))
            raise
        return len(pending)

def queue_checkpoints():
    while True:
        time.sleep(QUEUE_CHECKPOINT_SECONDS)
        try:
            checkpoint_queues()
        except sqlite3.Error:
            pass  # the cursors stay pending; the next tick tries again

def drop_finished(executions, keep=None):
    """Bound the live map: finished calls beyond the newest `keep` leave it.
    History keeps every event; this map only feeds the current cards."""
    keep = QUEUE_FINISHED_KEPT if keep is None else keep
    if len(executions) <= 2 * keep:
        return 0
    # Baseline rows carry no sequence; their order in the map stands in for it.
    finished = sorted((row.get('seq', 0), place, key) for place, (key, row) in enumerate(executions.items())
                      if row.get('state') not in QUEUE_LIVE_STATES)
    extra = finished[:max(0, len(finished) - keep)]
    for _, _, key in extra:
        del executions[key]
    return len(extra)

def queue_baseline(row,source_id,service_id=None):
    with LOCK:
        state={'source_id':source_id,'service_id':service_id,'queue_kind':'model','baseline_cursor':row['event_cursor'],
            'executions':{r['id']:{'state':r['state'],'owner':r['owner'],'grant_id':r['grant_id'],
                'resource_id':r.get('resource'), 'model':r.get('model'),
                'state_at':r.get('created') if r['state']=='queued' else r.get('updated')} for r in row['requests']},
            'baseline_observed_at':row['observed_at']}
        # A journal's baseline lists every call it still holds, finished or not.
        drop_finished(state['executions'])
        CURRENT.setdefault('queues',{})[source_id]=state
        CURRENT['queue']=state  # compatibility only; the UI uses the source-separated map
        save_projection('queues');DB.commit()

def source(name, cadence, fn):
    while True:
        started = time.time()
        try:
            sample = fn()
            with LOCK:
                SOURCES[name] = {'ok': True, 'checked': time.time(), 'sample': sample or time.time(), 'cadence': cadence}
                changed()
        except Exception as e:
            # Never log HTTP bodies, credentials, prompts or tool results.
            with LOCK:
                prior = SOURCES.get(name, {})
                SOURCES[name] = {**prior, 'ok': False, 'checked': time.time(), 'cadence': cadence, 'error': type(e).__name__}
                changed()
        time.sleep(max(1, cadence - (time.time()-started)))

def queue_event(row,source_id,service_id=None):
    """Only allowlisted committed service metadata reaches the viewer/history."""
    value=row['event']
    title=f'{value.get("owner") or "Capacity"} · {value["kind"]} {value.get("state") or "unknown"}'
    reason=value.get('reason')
    if reason and value['kind']=='grant' and value['state']!='queued' and reason not in ('yield_requested','release_requested'):
        reason='last handoff: '+reason
    detail=' · '.join(str(x) for x in (value.get('model'),reason,
                        'grant '+str(value['grant_id'])[:8] if value.get('grant_id') else None,
                        'call '+str(value['execution_id'])[:8] if value.get('execution_id') else None,
                        'event '+str(value['seq'])) if x)
    with LOCK:
        state=CURRENT.setdefault('queues',{}).setdefault(source_id,{'executions':{},'source_id':source_id,'service_id':service_id})
        CURRENT['queue']=state
        if value['kind']=='execution':
            known=state['executions'].get(value['execution_id'])
            previous=known.get('seq',0) if known else 0
            # A call no longer in the map was finished and dropped. An event at or
            # before the newest one already folded is a replay, not a new call.
            replay=known is None and value['seq']<=state.get('last_event_seq',0)
            if value['seq']>max(state.get('baseline_cursor',0),previous) and not replay:
                state['executions'][value['execution_id']]={'state':value['state'],'seq':value['seq'],
                    'owner':value.get('owner'),'grant_id':value.get('grant_id'),'resource_id':value.get('resource'), 'model':value.get('model'),
                    # A repeat of the same state doesn't restart its clock.
                    'state_at':known['state_at'] if known and known['state']==value['state'] and known.get('state_at') is not None else value.get('at')}
                if value['state'] not in QUEUE_LIVE_STATES:
                    drop_finished(state['executions'])
        if value['seq']>state.get('last_event_seq',0):
            state['last_event_seq']=value['seq']
            state['last_event_at']=value['at']
        event('model',f'queue/{source_id}/{value["seq"]}',value['at'],title,detail,actor=value.get('owner'),
              kind=value['kind'], metadata={**value, 'resource_id':value.get('resource_id') or value.get('resource'), 'service_id':service_id,
                                           'requester_id':value.get('owner')})

def rail_event(row,seat):
    value=row['event'];typ=value['type'];thread=row['thread'];now=row['observed_at']
    key=f'rail/{seat}/{thread}/{row["file"]}/{row["identity"]}/{row["offset"]}/{typ}'
    note=('source time' if typ=='rail.fifo_written' else 'observation time; native frame has no wall time')
    with LOCK:
        ident=f'{seat}@{thread}'
        a=CURRENT.setdefault(ident,{'seat':seat,'thread':'thread-'+str(thread),
                                    'alive':None,'receipt':'unknown','tools':0})
        file_key=row['file']+'/'+row['identity']
        cursors=a.setdefault('event_cursors',{})
        if row['offset']<=cursors.get(file_key,-1):return
        cursors[file_key]=row['offset']
        a.update(observed=now,progress=now,mode='event_stream',source='rail:'+seat)
        if typ=='observer.baseline':
            value_turn=value.get('turn') or {}
            a['turn_state']=('turn complete' if value_turn.get('status')=='complete' else
                             'turn ended with error' if value_turn.get('status')=='error' else
                             'turn open (inference state separate)' if value_turn.get('type')=='message.start'
                             else 'holder ready; no active turn evidenced')
            receipt=value.get('receipt') or {}
            a.update(receipt=receipt.get('status','unknown'),input=receipt.get('user_row_id'))
            a['tools']=value.get('tools')
        elif typ=='client.ready':a['turn_state']='holder ready; no active turn evidenced'
        elif typ=='client.accepted':a.update(receipt=value.get('status'),input=value.get('user_row_id'))
        elif typ=='message.start':a.update(turn_state='turn open (inference state separate)',tools=0)
        elif typ=='message.complete':
            a['turn_state']='turn complete' if value.get('status')=='complete' else 'turn ended (see terminal status)'
            # Turns that end in error one after another leave no post; count them.
            a['errors_in_a_row']=(a.get('errors_in_a_row') or 0)+1 if value.get('status')=='error' else 0
            if value.get('status')=='error':a['last_error_at']=value.get('source_at') or now
        elif typ=='tool.complete':a['tools']=(a.get('tools') or 0)+1
        save_projection(ident);DB.commit()
        event('agent',key,value.get('source_at') or now,f'{seat}@{thread} · {typ}',
              f'Thread {thread} · {value.get("status") or ""} · {note}',
              thread=thread,actor='hermes-'+seat)
    changed()

def rail_events(setting):
    seat=setting["name"]
    code=(HERE/'readers/rail-event-stream.py').read_text()
    while True:
        process=None
        try:
            with LOCK:
                cursors={r[0]:json.loads(r[1]) for r in DB.execute(
                    'SELECT file,value FROM rail_cursors WHERE seat=?',(seat,))}
            packed=base64.b64encode(zlib.compress(json.dumps(cursors,separators=(',',':')).encode(),9)).decode()
            args=['python3','-u','-c',code,'--all','--cursors-zb64',packed]
            if not cursors:args.append('--baseline-existing')
            target=setting['route']
            args=[*setting.get('command_prefix',[]),*args]
            process=subprocess.Popen([str(ROOT/'samcloud/bin/sc-ssh'),
                        target+' -- '+shlex.join(args)],stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,text=True,bufsize=1)
            STREAM_PROCESSES.add(process)
            for line in process.stdout:
                row=json.loads(line)
                if row.get('kind')=='rail_event':
                    rail_event(row,seat)
                    with LOCK:
                        with (STATE/'rail-events.jsonl').open('a') as output:
                            output.write(json.dumps({'seat':seat,**row})+'\n')
                            output.flush();os.fsync(output.fileno())
                elif row.get('kind')=='rail_cursor':
                    with LOCK:
                        DB.execute('INSERT OR REPLACE INTO rail_cursors VALUES(?,?,?)',
                                   (seat,row['key'],json.dumps(row['cursor'])))
                        DB.commit()
                with LOCK:
                    previous=SOURCES.get('rail:'+seat,{})
                    SOURCES['rail:'+seat]={**{k:v for k,v in previous.items() if k!='error'},'ok':True,'checked':time.time(),'sample':time.time(),
                        'mode':'event_stream','scope':'all rail threads',
                        'threads':row.get('threads',previous.get('threads'))}
                changed()
            raise ConnectionError('Rail event stream ended')
        except Exception as error:
            with LOCK:
                SOURCES['rail:'+seat]={**SOURCES.get('rail:'+seat,{}),'ok':False,
                    'checked':time.time(),'mode':'event_stream','error':type(error).__name__}
            changed()
        finally:
            if process is not None:
                if process.poll() is None:process.terminate()
                process.wait();STREAM_PROCESSES.discard(process)
        time.sleep(5)  # reconnect only; no periodic state read

def plane_metadata(kind, envelope):
    """Allowlisted publication metadata from the registry's SSE envelope."""
    payload = envelope.get('data')
    if not isinstance(payload, dict):
        payload = {}
    actor = next((payload.get(k) for k in ('author', 'actor', 'source', 'username', 'by')
                  if isinstance(payload.get(k), str) and payload.get(k)), None)
    thread = payload.get('thread_id')
    if type(thread) is not int:
        thread = None
    target = envelope.get('target')
    match = re.fullmatch(r'(doc|task|ticket):([1-9][0-9]*)', target or '') if isinstance(target, str) else None
    label = (match[1]+' '+match[2]) if match else kind
    action = kind.split('.', 1)[-1]
    title = ' · '.join(v for v in (actor, label, action) if v)
    ref = PLANE_URL+'/'+match[1]+'s/'+match[2] if match else None
    comment = payload.get('comment_id')
    detail = ('Comment '+str(comment)+' published' if type(comment) is int else 'Registry publication')
    metadata=history_store.dimensions(payload)
    metadata['event_type']=kind
    if kind == 'health.reported':
        if not metadata.get('service_id') and isinstance(target,str) and re.fullmatch(r'[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+',target):
            metadata['service_id']=target
        title=(metadata.get('service_id') or 'Service')+' · heartbeat'
        detail='Service health report; not a compute measurement or job completion'
    if kind.startswith('lease.'):
        if not metadata.get('lease_id') and isinstance(payload.get('id'),str):
            metadata.update(history_store.dimensions({'lease_id':payload['id']}))
        title=(metadata.get('service_id') or metadata.get('holder') or 'Unattributed service')+' · '+kind
        detail=' · '.join(str(x) for x in (metadata.get('model'),metadata.get('lease_id'),metadata.get('resource_id'),
                      str(metadata['memory_mb'])+' MB' if 'memory_mb' in metadata else None) if x)
        detail=detail or 'Registry lease event; source did not provide join IDs'
    return {'actor':actor, 'thread_id':thread, 'source_at':stamp(envelope.get('timestamp')) or None,
            'title':title, 'detail':detail+' · content omitted', 'ref':ref, 'metadata':metadata}

def plane_events():
    """Identity-visible registry SSE, without subscribing/receipting any object."""
    while True:
        try:
            with LOCK:
                saved=DB.execute('SELECT cursor FROM stream_cursors WHERE source=?',('plane',)).fetchone()
            auth=Path(CONFIG.get('auth_header',str(ROOT/'.samcloud/token.hdr'))).expanduser().read_text().strip().split(': ',1)[1]
            headers={'Authorization':auth,'Accept':'text/event-stream'}
            if saved:headers['Last-Event-ID']=str(saved[0])
            with urlopen(Request(API_BASE+'/events',headers=headers),timeout=45) as response:
                frame={}
                for raw in response:
                    line=raw.decode('utf-8','replace').rstrip('\r\n')
                    with LOCK:
                        SOURCES['plane']={'ok':True,'checked':time.time(),'sample':time.time(),
                            'mode':'event_stream','scope':'registry events visible to codex; no new subscriptions'}
                    changed()
                    if line.startswith(':'):continue
                    if ':' in line:
                        name,value=line.split(':',1);frame[name]=value.lstrip()
                    elif not line and frame:
                        kind=frame.get('event','unknown');cursor=frame.get('id')
                        data=json.loads(frame.get('data','{}'))
                        if isinstance(data,dict) and cursor and str(cursor).isdigit():
                            meta=plane_metadata(kind,data)
                            actor=meta['actor'];thread=meta['thread_id']
                            event('model' if kind.startswith('lease.') else 'plane','registry/'+str(cursor),meta['source_at'] or time.time(),
                                  meta['title'],meta['detail']+' · registry event '+str(cursor),meta['ref'],
                                  thread=thread,actor=actor, metadata=meta['metadata'],kind=kind,
                                  event_id='plane:registry/'+str(cursor))
                            with LOCK:
                                with (STATE/'plane-events.jsonl').open('a') as output:
                                    output.write(json.dumps({'kind':'plane_event','cursor':int(cursor),
                                        'event_type':kind,'source_at':meta['source_at'],
                                        'observed_at':time.time(),'thread_id':thread,'actor':actor,
                                        'ref':meta['ref'],'title':meta['title'],'detail':meta['detail'],
                                        'metadata':meta['metadata']})+'\n')
                                    output.flush();os.fsync(output.fileno())
                                DB.execute('INSERT OR REPLACE INTO stream_cursors VALUES(?,?)',('plane',int(cursor)))
                                DB.commit()
                        frame={}
            raise ConnectionError('Registry SSE ended')
        except Exception as error:
            with LOCK:
                SOURCES['plane']={**SOURCES.get('plane',{}),'ok':False,
                    'checked':time.time(),'mode':'event_stream','error':type(error).__name__}
            changed()
        time.sleep(5)

def queue_events(setting):
    """One SSH event subscription, replayed by durable cursor on reconnect."""
    journal=setting['journal']
    if not Path(journal).is_absolute():
        raise ValueError('Absolute journal path required')
    identity=setting.get('source_id') or hashlib.sha256(json.dumps([setting['route'],journal]).encode()).hexdigest()
    source_name='queue:'+setting['name']
    code=(HERE/'readers/queue-event-stream.py').read_text()
    with LOCK:
        SOURCES[source_name]={'ok':False,'checked':time.time(),'mode':'event_stream','source_id':identity[:12],
            'service_id':setting.get('service_id'),'resource_ids':setting.get('resource_ids',[]),'queue_kind':'model'}
    while True:
        process=None
        try:
            with LOCK:
                cursor=DB.execute('SELECT cursor FROM stream_cursors WHERE source=?',(identity,)).fetchone()
                after=cursor[0] if cursor else 0
            remote=setting['route']+' -- '+shlex.join([setting.get('python','/usr/bin/python3'),'-u','-c',code,
                                                          '--journal',journal,'--after',str(after)])
            process=subprocess.Popen([str(ROOT/'samcloud/bin/sc-ssh'),remote],
                                      stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True,bufsize=1)
            STREAM_PROCESSES.add(process)
            for line in process.stdout:
                row=json.loads(line)
                if row.get('kind')=='queue_baseline':
                    with LOCK:
                        queue_baseline(row,identity[:12],setting.get('service_id'))
                        with (STATE/'queue-events.jsonl').open('a') as output:
                            output.write(json.dumps({'source':identity,'service_id':setting.get('service_id'),**row})+'\n')
                            output.flush();os.fsync(output.fileno())
                if row.get('kind')=='queue_event':
                    queue_event(row,identity[:12],setting.get('service_id'))
                    # Archive every event, not just the bounded cards. Cursor
                    # follows archive+viewer commit; reconnect may duplicate raw
                    # rows after a crash, but (source,seq) remains idempotent.
                    with LOCK:
                        with (STATE/'queue-events.jsonl').open('a') as output:
                            output.write(json.dumps({'source':identity,'service_id':setting.get('service_id'),**row})+'\n')
                            output.flush();os.fsync(output.fileno())
                        # Saved with the projection by checkpoint_queues().
                        PENDING_QUEUE_CURSORS[identity]=row['event']['seq']
                with LOCK:
                    SOURCES[source_name]={'ok':True,'checked':time.time(),'sample':time.time(),
                                      'source_id':identity[:12],'service_id':setting.get('service_id'),'resource_ids':setting.get('resource_ids',[]),'mode':'event_stream','queue_kind':'model','cursor':row.get('event',{}).get('seq',row.get('after'))}
                changed()
            raise ConnectionError('Event subscription ended')
        except Exception as error:
            with LOCK:
                SOURCES[source_name]={**SOURCES.get(source_name,{}),'ok':False,'checked':time.time(),
                                  'error':type(error).__name__,'mode':'event_stream'}
            changed()
        finally:
            try:
                checkpoint_queues()  # the next subscription resumes from a saved cursor
            except sqlite3.Error:
                pass
            if process is not None:
                if process.poll() is None:process.terminate()
                process.wait()
                STREAM_PROCESSES.discard(process)
        time.sleep(5)  # transport reconnect only, not queue/state polling


def image_snapshot(row, source_id, setting):
    """Fold allowlisted observed state, without inventing lifecycle history."""
    if row.get('schema') != 1:
        raise ValueError('unsupported image snapshot')
    projection = image_store.project(row, wire=True)
    observed = image_store.number(row['observed_at'])
    version = image_store.revision(projection)
    if row.get('snapshot_id') != version:
        raise ValueError('image snapshot identity mismatch')
    resources = setting.get('resource_ids', [])
    if len(resources) != 1 or not setting.get('service_id'):
        raise ValueError('image source needs explicit single resource/service binding')
    base_meta = {'service_id': setting['service_id'], 'resource_id': resources[0]}
    with LOCK:
        previous = CURRENT.setdefault('queues', {}).get(source_id)
        if previous is not None:
            if previous.get('queue_kind') != 'image':
                raise ValueError('source identity already belongs to another reader')
            if previous.get('store_id') != projection['store_id']:
                raise ValueError('image store replaced; explicit source reconciliation required')
            if set(previous['jobs']) - set(projection['jobs']):
                raise ValueError('image jobs disappeared; coverage unknown')
            if any(previous['jobs'][jid]['created_at'] != job['created_at']
                   for jid, job in projection['jobs'].items() if jid in previous['jobs']):
                raise ValueError('image job identity changed')
        events = []
        if previous is None:
            events.append({'kind': 'image_store_event', 'id': f'model:image/{source_id}/{projection["store_id"]}/baseline/{observed}',
                'at': observed, 'title': 'Image service · baseline observed',
                'detail': f'{len(projection["jobs"])} stored jobs · prior lifecycle not replayed',
                'actor': None, 'event_type': 'image_store_snapshot', 'metadata': base_meta})
        else:
            for jid, job in projection['jobs'].items():
                def signature(value, snapshot):
                    return ({k: v for k, v in value.items() if k != 'updated_at'},
                            snapshot['debt'].get(jid), jid in snapshot['unresolved_job_ids'],
                            snapshot['delivery'].get(jid))
                old = previous['jobs'].get(jid)
                if old is not None and signature(old, previous) == signature(job, projection):
                    continue
                batch_id = next((bid for bid, b in projection['warm_batches'].items() if jid in b['members']), None)
                meta = {**base_meta, 'job_id': jid, 'lease_id': job['lease_id'],
                        'output_file_id': job['output_file_id'], 'batch_id': batch_id,
                        'state': job['state'], 'requester_id': job['owner']}
                events.append({'kind': 'image_store_event', 'id': f'model:image/{source_id}/{projection["store_id"]}/{jid}/{observed}',
                    'at': observed, 'title': f'{job["owner"]} · image {jid} · observed {job["state"]}',
                    'detail': 'Snapshot observation; intermediate states may be unobserved · '
                              f'attempts {job["attempts"]} · store debt {jid in projection["debt"]} · '
                              f'delivery pending {projection["delivery"].get(jid,{}).get("pending",False)}',
                    'actor': job['owner'], 'event_type': 'image_job_observed', 'metadata': meta})
        if events:
            with (STATE/'image-store-events.jsonl').open('a') as archive:
                for value in events:
                    archive.write(json.dumps(value)+'\n')
                archive.flush(); os.fsync(archive.fileno())
            for value in events:
                event('model', value['id'], value['at'], value['title'], value['detail'],
                      actor=value['actor'], metadata=value['metadata'], kind=value['event_type'], event_id=value['id'])
        CURRENT['queues'][source_id] = {**projection, 'queue_kind': 'image', 'source_id': source_id,
            'service_id': setting['service_id'], 'resource_ids': resources,
            'snapshot_id': version, 'observed_at': observed}
        save_projection('queues'); DB.commit()


def image_stream_row(row, source_name, source_id, setting):
    try:
        _image_stream_row(row, source_name, source_id, setting)
    except Exception as exc:
        with LOCK:
            SOURCES[source_name] = {**SOURCES.get(source_name, {}), 'ok': False,
                'checked': time.time(), 'queue_kind': 'image', 'mode': 'event_stream',
                'source_id': source_id, 'service_id': setting['service_id'],
                'resource_ids': setting['resource_ids'], 'error': type(exc).__name__}
        changed()
        raise


def _image_stream_row(row, source_name, source_id, setting):
    observed = image_store.number(row['observed_at'])
    kind = row.get('kind')
    if kind == 'image_store_snapshot':
        image_snapshot(row, source_id, setting)
        available, error = True, None
    elif kind == 'image_store_heartbeat':
        available = image_store.flag(row['available']) and source_id in CURRENT.get('queues', {})
        error = row.get('error_type')
    elif kind == 'image_store_unavailable':
        available, error = False, row.get('error_type')
    else:
        raise ValueError('unexpected image stream record')
    if error is not None and (not isinstance(error, str) or not re.fullmatch(r'[A-Z][A-Za-z0-9_]{0,79}', error)):
        error = 'SourceUnavailable'
    with LOCK:
        SOURCES[source_name] = {'ok': available, 'checked': time.time(),
            'sample': observed, 'mode': 'event_stream', 'queue_kind': 'image',
            'source_id': source_id, 'service_id': setting['service_id'],
            'resource_ids': setting['resource_ids'], 'error': error}
    changed()


def image_events(setting):
    path = setting['store']
    if not Path(path).is_absolute() or len(setting.get('resource_ids', [])) != 1 or not setting.get('service_id'):
        raise ValueError('image source needs absolute path and explicit service/resource')
    identity = setting.get('source_id') or hashlib.sha256(json.dumps(['image-store', setting['route'], path]).encode()).hexdigest()
    source_id, source_name = identity[:12], 'queue:'+setting['name']
    with LOCK:
        SOURCES[source_name] = {'ok': False, 'checked': time.time(), 'mode': 'event_stream',
            'queue_kind': 'image', 'source_id': source_id, 'service_id': setting['service_id'],
            'resource_ids': setting['resource_ids']}
    code = (HERE/'image_store.py').read_text()
    while True:
        process = None
        try:
            remote = setting['route']+' -- '+shlex.join([setting.get('python', '/usr/bin/python3'), '-u', '-c', code, '--store', path])
            process = subprocess.Popen([str(ROOT/'samcloud/bin/sc-ssh'), remote],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1)
            STREAM_PROCESSES.add(process)
            for line in process.stdout:
                image_stream_row(json.loads(line), source_name, source_id, setting)
            raise ConnectionError('Image metadata subscription ended')
        except Exception as exc:
            with LOCK:
                SOURCES[source_name] = {**SOURCES.get(source_name, {}), 'ok': False,
                    'checked': time.time(), 'error': type(exc).__name__}
            changed()
        finally:
            if process is not None:
                if process.poll() is None: process.terminate()
                process.wait(); STREAM_PROCESSES.discard(process)
        time.sleep(5)  # Viewer reconnect only; no workload dispatch or state poll.


def source_error(exc):
    """Fixed reader refusals are shown as written; anything else by type only."""
    return str(exc) if isinstance(exc, model_service_reader.ReadError) else type(exc).__name__


def model_service_read(setting, source_name):
    """One bounded read of a service's own reader, folded into its queue row.

    `setting` comes from model_service_reader.settings. A refused or failed
    read raises before anything is replaced, so the last good rows remain.
    """
    text = ssh(setting['route'], shlex.join(model_service_reader.command(setting)),
               timeout=setting['timeout'], stdin=subprocess.DEVNULL)
    projection = model_service_reader.project(model_service_reader.parse(text), setting)
    source_id = setting['source_id']
    with LOCK:
        previous = CURRENT.setdefault('queues', {}).get(source_id)
        if previous is not None and previous.get('reader') != model_service_reader.KIND:
            raise model_service_reader.ReadError('source identity already belongs to another reader')
        CURRENT['queues'][source_id] = projection
        if previous is None or any(previous.get(k) != v for k, v in projection.items() if k != 'observed_at'):
            save_projection('queues'); DB.commit()
        SOURCES[source_name] = {'ok': True, 'checked': time.time(), 'sample': projection['observed_at'],
            'mode': 'poll', 'cadence': setting['interval'], 'queue_kind': 'model',
            'reader': model_service_reader.KIND, 'source_id': source_id,
            'service_id': setting['service_id'], 'resource_ids': setting['resource_ids']}
        if projection.get('coverage') and not projection['coverage']['complete']:
            # The read worked and its reader left mandatory rows out. Say so on the source.
            SOURCES[source_name]['incomplete'] = {unit: projection['coverage']['omitted_'+unit]
                                                  for unit in ('calls', 'turns', 'images')}
    changed()
    return projection['observed_at']


def model_service_polls(setting, cycles=None):
    """One thread per source: reads never overlap, and each has a hard limit."""
    setting = model_service_reader.settings(setting)
    source_name = 'queue:'+setting['name']
    described = {'mode': 'poll', 'cadence': setting['interval'], 'queue_kind': 'model',
        'reader': model_service_reader.KIND, 'source_id': setting['source_id'],
        'service_id': setting['service_id'], 'resource_ids': setting['resource_ids']}
    with LOCK:
        SOURCES.setdefault(source_name, {'ok': False, 'checked': time.time(), **described})
    while cycles is None or cycles > 0:
        started = time.time()
        try:
            model_service_read(setting, source_name)
        except Exception as exc:
            # Keep the last good `sample`: `checked` says when we last tried.
            with LOCK:
                SOURCES[source_name] = {**SOURCES.get(source_name, {}), **described, 'ok': False,
                    'checked': time.time(), 'error': source_error(exc)}
            changed()
        if cycles is not None:
            cycles -= 1
            if not cycles: break
        time.sleep(max(1, setting['interval'] - (time.time()-started)))


def queue_source(setting):
    kind = setting.get('kind', 'model-journal')
    try:
        if kind == 'model-journal': queue_events(setting)
        elif kind == 'image-store': image_events(setting)
        elif kind == model_service_reader.KIND: model_service_polls(setting)
        else: raise ValueError('unsupported queue reader kind')
    except Exception as exc:
        with LOCK:
            SOURCES['queue:'+str(setting.get('name'))] = {'ok': False, 'checked': time.time(),
                'queue_kind': 'image' if kind == 'image-store' else
                              'model' if kind == model_service_reader.KIND else 'unknown',
                'resource_ids': setting.get('resource_ids', []), 'error': source_error(exc)}
        changed()

def close_streams():
    for process in tuple(STREAM_PROCESSES):
        if process.poll() is None:process.terminate()

atexit.register(close_streams)

def plane():
    # Durable object comments, not ephemeral event-bus history. Fixed scope for v0.
    for kind, ident in OBJECTS:
        row = api(f'{kind}/{ident}')
        created = row.get('created_at')
        if stamp(created) >= time.time()-86400:
            event('plane', f'{kind}/{ident}/created', created,
                  f'{kind[:-1].title()} {ident} created',
                  f'Thread {row.get("thread_id", "—")} · assignee {row.get("assignee") or "—"} · creation is not delivery',
                  f'{PLANE_URL}/{kind}/{ident}')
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
                  f'{PLANE_URL}/{kind}/{ident}')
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
    for line in tail(Path(CONFIG['legacy_agent_log']).expanduser()).splitlines():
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
                   'input': receipt.get('user_row_id'),'mode':'sampled','sample_cadence':900}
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

def resource_row(row):
    safe = {k: row.get(k) for k in ('id','device_id','type','model','specs','utilisation', 'last_stats', 'status', 'available_memory_mb','expiry_policy')}
    for name in ('leases','queue','unsettled'):
        safe[name] = [dict({k: lease.get(k) for k in ('id','lease_id','service_id','agent_id','model','memory_mb','exclusive','priority',
                      'granted_at','created_at','status','queue_position','settled_at','expired_at')},
                          id=lease.get('id') or lease.get('lease_id'))
                      for lease in row.get(name, [])]
    if any(not isinstance(lease['id'], str) or not lease['id']
           for name in ('leases','queue','unsettled') for lease in safe[name]):
        raise ValueError('lease snapshot missing identity')
    # Resource detail includes queued rows in `leases` as well as its queue
    # summary. Only an explicit active status is a current reservation.
    queued = {lease['id']: lease for lease in safe['queue']}
    unsettled = {lease['id'] for lease in safe['unsettled']}
    active, unknown = {}, {}
    if set(queued) & unsettled:
        raise ValueError('conflicting queue and unsettled lease snapshot')
    for lease in safe['leases']:
        ident = lease['id']
        if lease['status'] == 'queued':
            if ident in unsettled:
                raise ValueError('queued lease also unsettled')
            queued[ident] = {**queued.get(ident, {}), **lease}
        elif lease['status'] == 'active':
            if ident in queued or ident in unsettled:
                raise ValueError('active lease also queued or unsettled')
            active[ident] = lease
        elif ident not in queued and ident not in unsettled:
            unknown[ident] = lease
    if set(active) & set(queued) or set(unknown) & (set(active) | set(queued)):
        raise ValueError('conflicting lease statuses')
    safe.update(leases=list(active.values()), queue=list(queued.values()),
                unknown_leases=list(unknown.values()))
    with LOCK:
        old = CURRENT.setdefault('resources',{}).get(row.get('id'),{})
        CURRENT['resources'][row.get('id')]=safe
    old_ids = {x['id']: x for x in old.get('leases', []) if x.get('status') == 'active'}
    new_ids = {x['id']: x for x in safe['leases']}
    for ident, lease in new_ids.items():
        if ident not in old_ids:
            event('model', ident, lease['granted_at'],
                  (lease.get('service_id') or 'Unattributed service')+' · reservation observed',
                  f'{ident} · {"whole device" if lease.get("exclusive") else str(lease["memory_mb"])+" MB"} reserved · not an inference admission or proof of execution',
                  kind='resource.observed', metadata={**lease,'lease_id':ident,'resource_id':row.get('id')})
    for ident in old_ids.keys()-new_ids.keys():
        event('model', f'{ident}/absent/{int(time.time())}', time.time(), 'Lease no longer in active snapshot',
              f'{ident} · release time/cause not available', kind='resource.absent',
              metadata={'lease_id':ident,'resource_id':row.get('id')})
    return stamp(row.get('last_stats'))

def resource():
    catalogue=api('resources')
    if not isinstance(catalogue,list):
        raise ValueError('Registry resource catalogue must be a list')
    selected=[x for x in catalogue if x.get('type') in CONFIG.get('resource_types',['gpu','compute'])]
    wanted=CONFIG.get('resource_ids')
    if wanted is not None:
        selected=[x for x in catalogue if x.get('id') in wanted]
    visible=set()
    for item in selected:
        rid=item['id'];visible.add(rid)
        try:
            row=api('resources/'+rid);sample=resource_row(row)
            with LOCK:SOURCES['resource:'+rid]={'ok':True,'checked':time.time(),'sample':sample}
        except Exception as error:
            with LOCK:SOURCES['resource:'+rid]={'ok':False,'checked':time.time(),'error':type(error).__name__}
    with LOCK:
        CURRENT['resources']={k:v for k,v in CURRENT.get('resources',{}).items() if k in visible}
        CURRENT.pop('resource',None)
    return time.time()

def ssh(target, command, timeout=12, stdin=None):
    p = subprocess.run([str(ROOT/'samcloud/bin/sc-ssh'), f'{target} -- {command}'],
                       capture_output=True, stdin=stdin, timeout=timeout)
    if p.returncode:
        raise RuntimeError('SSH observation failed')
    return p.stdout.decode(errors='replace')

def host_configs():
    """Configured host sample logs as (source name, setting). The single legacy
    `host` entry keeps its source name; each `hosts` entry is `host:<name>`."""
    rows=[('host',CONFIG['host'])] if CONFIG.get('host') else []
    for setting in CONFIG.get('hosts',[]):
        rows.append(('host:'+setting['name'],setting))
    return rows

def host(setting=None, source_name='host'):
    setting=setting or CONFIG['host']
    rows = []
    for line in ssh(setting['route'],'tail -n 20 '+shlex.quote(setting['path'])).splitlines():
        try:
            rows.append(json.loads(line))
        except ValueError:
            pass
    samples = [r for r in rows if r.get('kind') == 'host_sample']
    powers = [r for r in rows if r.get('kind') == 'power_sample']
    if not samples:
        raise RuntimeError('No host sample')
    r = samples[-1]
    value = {'source':source_name,'resource_ids':setting.get('resource_ids',[]),'utc': r['utc'], 'pressure': r.get('memory_pressure_level', {}).get('text', '').strip(),
             'swap': r.get('swap', {}).get('text', '').strip(), 'load': r.get('load_average'),
             'boot': r.get('boot_id', {}).get('text', '').strip(),
             'power': powers[-1].get('power', {}) if powers else {}}
    with LOCK:
        CURRENT.setdefault('hosts',{})[source_name] = value
        if source_name == 'host':
            CURRENT['host'] = value
    return stamp(r['utc'])

def model_log():
    # Bounded, read-only tail. Only allowlisted operational lines leave the collector.
    text = ssh(CONFIG['legacy_gateway']['route'],'tail -n 1000 '+shlex.quote(CONFIG['legacy_gateway']['path']))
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
        when = dt.datetime.strptime(match[1], '%Y-%m-%d %H:%M:%S,%f').replace(tzinfo=ZoneInfo(CONFIG.get('log_timezone','UTC'))).timestamp()
        if when < time.time()-86400:
            continue
        event('model', hashlib.sha256(line.encode()).hexdigest(), when, title, body + ' · unjoined')
    # Transport read freshness, not proof of active work or log progress.
    return time.time()

def browser_snapshot(wall=False):
    """Project current browser data without replaying the execution archive."""
    with LOCK:
        current = ({k: CURRENT[k] for k in ('resources', 'hosts') if k in CURRENT}
                   if wall else CURRENT.copy())
        def live_queue(queue):
            if 'executions' not in queue:
                return queue.copy()
            live = (model_service_reader.LIVE_STATES if queue.get('reader') == model_service_reader.KIND
                    else ('queued', 'running', 'uncertain'))
            return {**queue, 'executions': {
                key: row for key, row in queue['executions'].items()
                if row.get('state') in live}}
        if 'queues' in CURRENT:
            current.pop('queue', None)  # the old alias duplicates a source
            current['queues'] = {key: live_queue(q) for key, q in CURRENT['queues'].items()
                                 if not wall or q.get('queue_kind') != 'image'}
        elif 'queue' in current:
            current['queue'] = live_queue(current['queue'])
        now = time.time()
        result = {'now': now, 'revision': REVISION, 'sources': SOURCES.copy(),
                  'current': current, 'history_revision': HISTORY_REVISION,
                  'attention': attention.derive(CURRENT, SOURCES, now)}
    if not wall:
        result.update(runs=run_catalog(), supervision=json.loads((HERE/'supervision.json').read_text()))
    return result


def snapshot():
    with LOCK:
        # Busy model logs must not evict the quieter publication lane from the view.
        rows = [dict(r) for lane in ('plane', 'agent', 'model')
                for r in DB.execute('''SELECT e.*,d.thread_id,d.actor FROM events e
                    LEFT JOIN event_dimensions d ON d.event_id=e.id
                    WHERE lane=? ORDER BY at DESC LIMIT 240''', (lane,))]
        return {'now': time.time(), 'revision':REVISION,'sources': SOURCES.copy(), 'current': CURRENT.copy(),
                'attention': attention.derive(CURRENT, SOURCES, time.time()),
                'events': sorted(rows, key=lambda r: r['at'], reverse=True),
                'history_revision':HISTORY_REVISION,'runs':run_catalog(),
                'supervision':json.loads((HERE/'supervision.json').read_text())}


def run_catalog():
    try:
        return json.loads((HERE/'runs.json').read_text())
    except (OSError,ValueError):
        return []


@contextmanager
def history_reader():
    with HISTORY_LOCK:
        if HISTORY_DB is None:
            yield None
            return
        filename = HISTORY_DB.execute('PRAGMA database_list').fetchone()[2]
        if not filename:  # A private in-memory store has only one connection.
            yield HISTORY_DB
            return
    with closing(sqlite3.connect(Path(filename).as_uri()+'?mode=ro', uri=True)) as reader:
        reader.row_factory = sqlite3.Row
        reader.execute('BEGIN')
        yield reader


def history_result(query):
    def value(name, default=None):
        return query.get(name,[default])[0]
    before=json.loads(value('before')) if value('before') else None
    if before is not None and (not isinstance(before,list) or len(before)!=2 or
                              type(before[0]) not in (int,float) or not isinstance(before[1],str)):
        raise ValueError('Invalid cursor')
    with history_reader() as reader:
        if reader is None:
            return {'events':[],'more':False,'counts':{},'services':[],'resources':[],
                    'coverage':{'note':'History index unavailable'}}
        return history_store.query(reader,start=float(value('start',0)),
            end=float(value('end',time.time())),limit=int(value('limit',300)),before=before,
            service=value('service'),actor=value('actor'),thread=value('thread'),resource=value('resource'),
            capacity=value('capacity')=='1',heartbeats=value('heartbeats')=='1',
            lease_events=value('lease_events')=='1',
            archive_count=value('archive_count')!='0', match_counts=value('match_counts')!='0')


def utilisation_result(query):
    def value(name, default=None):
        return query.get(name,[default])[0]
    now=time.time()
    end=float(value('end',now)); start=float(value('start',end-12*3600))
    with LOCK:
        resources={k:dict(v) for k,v in CURRENT.get('resources',{}).items()}
        fresh={k for k in resources if SOURCES.get('resource:'+k,{}).get('ok')
               and now-SOURCES['resource:'+k].get('checked',0)<90}
    # Only a fresh registry read can say a lease is still held now.
    active=[lease['id'] for k in fresh for lease in resources[k].get('leases',[])]
    with history_reader() as reader:
        if reader is None:
            raise OSError('History index unavailable')
        result=history_store.utilisation(reader,start=start,end=end,
            buckets=int(value('buckets',120)),active=active,now=now)
    known={row['resource_id'] for row in result['resources']}
    for rid in sorted(set(resources)-known):
        result['resources'].append({'resource_id':rid,'spans':[],'spans_omitted':0,'services':{},
            'reserved':[0.0]*result['range']['buckets'],'unknown':[0.0]*result['range']['buckets'],
            'waiting':[0]*result['range']['buckets'],'reporting':[0]*result['range']['buckets']})
    for row in result['resources']:
        live=resources.get(row['resource_id'],{})
        total=(live.get('utilisation') or {}).get('memory_total_mb')
        row['device_id']=live.get('device_id')
        row['memory_total_mb']=total if type(total) in (int,float) and total>0 else None
        row['registry_fresh']=row['resource_id'] in fresh
    result['resources'].sort(key=lambda r:r['resource_id'])
    return result


def backfill_history():
    global HISTORY_REVISION
    db=history_store.connect(STATE/'history.sqlite')
    with LOCK:
        SOURCES['history']={'ok':True,'state':'indexing','checked':time.time(),'sample':time.time()}
    try:
        # The folds read the plane archive themselves and take seconds. They go
        # first so a long import of the other archives doesn't hold them back.
        history_store.fold_lease_archive(db,STATE/'plane-events.jsonl')
        history_store.fold_tick_archive(db,STATE/'plane-events.jsonl')
        history_store.import_archives(db,[STATE/name for name in (
            'plane-events.jsonl','rail-events.jsonl','queue-events.jsonl','image-store-events.jsonl')])
        with LOCK:
            SOURCES['history']={'ok':True,'state':'ready','checked':time.time(),'sample':time.time(),
                'note':'Indexed retained event archives; old missing identifiers remain unknown'}
        HISTORY_REVISION+=1
    except Exception as error:
        with LOCK:
            SOURCES['history']={'ok':False,'state':'partial','checked':time.time(),
                'error':type(error).__name__,'note':'Import stopped; raw archives untouched'}
    finally:
        db.close();changed()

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
        path=urlsplit(self.path)
        if path.path in ('/api/history','/api/history/export'):
            if not self.allowed():return self.send(401,{'error':'unlock required'})
            try:
                params=parse_qs(path.query)
                if path.path.endswith('/export'):params['limit']=['2000']
                result=history_result(params)
                result['export_note']='Metadata page only; follow next cursor for more' if path.path.endswith('/export') else None
                return self.send(200,result)
            except (ValueError,TypeError,OverflowError):
                return self.send(400,{'error':'Invalid history query'})
        if path.path == '/api/utilisation':
            if not self.allowed():return self.send(401,{'error':'unlock required'})
            try:
                return self.send(200,utilisation_result(parse_qs(path.query)))
            except (ValueError,TypeError,OverflowError):
                return self.send(400,{'error':'Invalid utilisation query'})
            except OSError:
                return self.send(503,{'error':'History index unavailable'})
        if self.path == '/health':
            return self.send(200, {'viewer': 'up', 'note': 'Not a statement about observed systems'})
        if self.path == '/api/evals':
            if not self.allowed():
                return self.send(401, {'error': 'unlock required'})
            try:
                return self.send(200, eval_watch.snapshot(STATE, time.time()))
            except (OSError, KeyError, TypeError, ValueError):
                return self.send(503, {'error': 'Eval sources unavailable'})
        if self.path in ('/api/wall', '/api/dashboard'):
            if not self.allowed():
                return self.send(401, {'error': 'unlock required'})
            return self.send(200, browser_snapshot(wall=self.path == '/api/wall'))
        if self.path == '/api/state':
            return self.send(200, snapshot()) if self.allowed() else self.send(401, {'error': 'unlock required'})
        if self.path == '/api/stream':
            if not self.allowed():return self.send(401,{'error':'unlock required'})
            self.send_response(200)
            self.send_header('Content-Type','text/event-stream')
            self.send_header('Cache-Control','no-store')
            self.send_header('X-Accel-Buffering','no')
            self.end_headers()
            try:
                while True:
                    current=snapshot()
                    revision=current['revision']
                    self.wfile.write(('event: state\ndata: '+json.dumps(current)+'\n\n').encode())
                    self.wfile.flush()
                    while True:
                        with CHANGED:
                            updated=CHANGED.wait_for(lambda:REVISION!=revision,20)
                        if updated:break
                        self.wfile.write(b': transport heartbeat\n\n')
                        self.wfile.flush()
            except (BrokenPipeError,ConnectionError,OSError):
                return
        files = {'/': ('index.html', 'text/html; charset=utf-8'), '/app.js': ('app-v2.js', 'text/javascript'),
                 '/app-v2.js': ('app-v2.js', 'text/javascript'), '/style.css': ('style.css', 'text/css')}
        files.update({'/evals': ('evals.html', 'text/html; charset=utf-8'),
                      '/evals.js': ('evals.js', 'text/javascript'),
                      '/wall': ('wall.html', 'text/html; charset=utf-8'),
                      '/wall.js': ('wall.js', 'text/javascript'),
                      '/utilisation': ('utilisation.html', 'text/html; charset=utf-8'),
                      '/utilisation.js': ('utilisation.js', 'text/javascript'),
                      '/utilisation.css': ('utilisation.css', 'text/css')})
        if path.path not in files:
            return self.send(404, {})
        name, kind = files[path.path]
        self.send(200, (HERE/name).read_bytes(), kind)

def main():
    global DB, KEY, HISTORY_DB
    def stop(signum,frame):
        close_streams()
        try:
            checkpoint_queues()
        except sqlite3.Error:
            pass
        raise SystemExit(0)
    signal.signal(signal.SIGTERM,stop)
    os.umask(0o077)
    STATE.mkdir(mode=0o700, exist_ok=True)
    keyfile = STATE/'viewer-key'
    if not keyfile.exists():
        keyfile.write_text(secrets.token_urlsafe(32))
    KEY = keyfile.read_text().strip()
    DB = sqlite3.connect(STATE/'timeline.sqlite', check_same_thread=False)
    DB.row_factory = sqlite3.Row
    DB.execute('CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY,lane TEXT,at REAL,seen REAL,title TEXT,detail TEXT,ref TEXT)')
    DB.execute('CREATE TABLE IF NOT EXISTS stream_cursors(source TEXT PRIMARY KEY,cursor INTEGER NOT NULL)')
    DB.execute('CREATE TABLE IF NOT EXISTS rail_cursors(seat TEXT,file TEXT,value TEXT,PRIMARY KEY(seat,file))')
    DB.execute('CREATE TABLE IF NOT EXISTS event_dimensions(event_id TEXT PRIMARY KEY,thread_id INTEGER,actor TEXT)')
    DB.execute('CREATE TABLE IF NOT EXISTS state_projection(key TEXT PRIMARY KEY,value TEXT)')
    HISTORY_DB=history_store.connect(STATE/'history.sqlite')
    CURRENT.update({r[0]:json.loads(r[1]) for r in DB.execute('SELECT key,value FROM state_projection')})
    for queue in CURRENT.get('queues',{}).values():
        # A projection saved before finished calls were bounded can hold every
        # call the journal ever ran. A reader's rows are its own tail; leave them.
        if not queue.get('reader') and isinstance(queue.get('executions'),dict):
            drop_finished(queue['executions'])
    if not CURRENT:
        # One-time migration from our existing metadata archives. Subsequent
        # restarts restore the event-derived projection, not a new worker poll.
        for filename in ('rail-events.jsonl','queue-events.jsonl'):
            path=STATE/filename
            if not path.exists():continue
            with path.open() as source_file:
                for line in source_file:
                    if not line.endswith('\n'):break
                    row=json.loads(line)
                    if row.get('kind')=='rail_event':rail_event(row,row['seat'])
                    elif row.get('kind')=='queue_baseline':queue_baseline(row,row['source'][:12])
                    elif row.get('kind')=='queue_event':queue_event(row,row['source'][:12])
        if 'queues' in CURRENT:
            save_projection('queues');DB.commit()
    enabled = set(os.environ.get('OBSERVATORY_SOURCES', 'plane-events,rail-events,queue,resource').split(','))
    for name, cadence, fn in [('plane', 20, plane), ('agent', 5, agents), ('resource', 15, resource), ('host', 30, host), ('gateway', 20, model_log)]:
        if name=='plane' and 'plane-events' in enabled:continue
        if name=='agent' and 'rail-events' in enabled:continue
        if name=='gateway' and 'queue' in enabled:continue
        if name not in enabled or name=='host':
            continue
        threading.Thread(target=source, args=(name, cadence, fn), daemon=True).start()
    if 'host' in enabled:
        for source_name, setting in host_configs():
            threading.Thread(target=source, args=(source_name, 30, lambda s=setting, n=source_name: host(s, n)), daemon=True).start()
    if 'queue' in enabled:
        threading.Thread(target=queue_checkpoints,daemon=True).start()
        for setting in CONFIG.get('queues',[]):
            threading.Thread(target=queue_source,args=(setting,),daemon=True).start()
    if 'rail-events' in enabled:
        for setting in CONFIG.get('rails',[]):
            threading.Thread(target=rail_events,args=(setting,),daemon=True).start()
    if 'plane-events' in enabled:
        threading.Thread(target=plane_events,daemon=True).start()
    threading.Thread(target=backfill_history,daemon=True).start()
    ThreadingHTTPServer((os.environ.get('OBSERVATORY_BIND', '0.0.0.0'), PORT), Handler).serve_forever()

if __name__ == '__main__':
    main()
