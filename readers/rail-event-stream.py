#!/usr/bin/env python3
"""Linux inotify reader of existing rail/native journals; metadata only.

No client modification, prompt, receipt or control. File offsets are resumable
cursors. Native frames lack event wall times: observation time is labelled as
such rather than substituted for execution time.
"""
import argparse
import base64
import ctypes
import json
import os
from pathlib import Path
import select
import struct
import time
import zlib


TYPES={'message.start','message.complete','tool.start','tool.complete','status.update'}


def metadata(frame,inbound=False):
    if not isinstance(frame,dict):return None
    if inbound:
        return {'type':'rail.fifo_written','source_at':frame.get('ts'),
                'chars':frame.get('chars'),'note':'FIFO write, not registry delivery acknowledgement'}
    if frame.get('type')=='ready':
        return {'type':'client.ready','plane':frame.get('plane_id'),'native':frame.get('stored_id')}
    if frame.get('type')=='accepted':
        receipt=frame.get('receipt') or {}
        return {'type':'client.accepted','status':receipt.get('status'),
                'user_row_id':receipt.get('user_row_id')}
    params=frame.get('params') or {}
    kind=params.get('type')
    if kind not in TYPES:return None
    payload=params.get('payload') or {}
    value={'type':kind,'seq':params.get('seq'),'session':params.get('session_id')}
    if kind=='message.complete':
        error=payload.get('error_surface') or {}
        value.update(status=payload.get('status'),response_present=bool(payload.get('text')),
                     error_layer=error.get('layer'),error_code=error.get('code'))
    elif kind in ('tool.start','tool.complete'):
        value['tool_id']=payload.get('tool_id')
    elif kind=='status.update':
        value['status_kind']=payload.get('kind')
    return value


def read_file(path,cursor,emit,thread):
    before=path.stat()
    identity=str(before.st_dev)+':'+str(before.st_ino)
    if cursor and cursor.get('identity')!=identity:
        raise RuntimeError('Journal identity changed; explicit cursor reconciliation required')
    offset=cursor.get('offset',0) if cursor else 0
    live_id=cursor.get('live_id') if cursor else None
    if before.st_size<offset:
        raise RuntimeError('Journal truncated; do not silently skip or replay')
    with path.open('rb') as source:
        source.seek(offset)
        while line:=source.readline():
            if not line.endswith(b'\n'):break
            start=offset;offset+=len(line)
            try:
                frame=json.loads(line)
                if isinstance(frame,dict) and frame.get('type')=='ready':
                    live_id=frame.get('live_id')
                params=frame.get('params',{}) if isinstance(frame,dict) else {}
                if live_id is not None and params.get('session_id') not in (None,live_id):
                    continue  # detached native work does not overwrite foreground state
                value=metadata(frame,path.name=='in.jsonl')
            except (ValueError,AttributeError,TypeError):
                value={'type':'observation.parse_error'}
            if value is not None:
                emit({'kind':'rail_event','observed_at':time.time(),'thread':thread,
                      'file':path.name,'identity':identity,'offset':offset,'start_offset':start,
                      'event':value})
    return {'identity':identity,'offset':offset,'live_id':live_id}


class FileWatch:
    def __init__(self,directories):
        self.libc=ctypes.CDLL(None,use_errno=True)
        self.libc.inotify_init1.argtypes=[ctypes.c_int]
        self.libc.inotify_add_watch.argtypes=[ctypes.c_int,ctypes.c_char_p,ctypes.c_uint32]
        self.fd=self.libc.inotify_init1(os.O_CLOEXEC|os.O_NONBLOCK)
        if self.fd<0:raise OSError(ctypes.get_errno(),'inotify init failed')
        self.directories={}
        try:
            self.add(directories)
        except BaseException:
            os.close(self.fd)
            raise

    def add(self,directories):
        for path in directories:
            if path in self.directories.values():continue
            wd=self.libc.inotify_add_watch(self.fd,os.fsencode(path),0x2|0x8|0x80|0x100|0x400|0x800)
            if wd<0:raise OSError(ctypes.get_errno(),'inotify watch failed')
            self.directories[wd]=path

    def wait(self,seconds):
        if not select.select([self.fd],[],[],seconds)[0]:return False
        data=os.read(self.fd,262144)
        pos=0
        while pos<len(data):
            wd,mask,cookie,size=struct.unpack_from('iIII',data,pos)
            pos+=16+size
            if mask & 0x4000:raise RuntimeError('inotify overflow; reconnect with durable cursors')
            if mask & (0x400|0x800|0x8000):raise RuntimeError('Journal directory replaced')
        return True

    def close(self):os.close(self.fd)


def stream(root,threads,cursors,emit,baseline_existing=False):
    watch=FileWatch([root/'threads'])  # thread creation is itself a filesystem event
    try:
        ready=True
        baseline=baseline_existing
        last_scope=None
        while True:
            if ready:
                numbers=(threads if threads is not None else sorted(int(p.name[7:])
                    for p in (root/'threads').glob('thread-*') if p.is_dir() and p.name[7:].isdigit()))
                directories=[root/'threads'/('thread-'+str(n)) for n in numbers]
                watch.add(directories)  # arm new threads before their initial read
                registry=json.loads((root/'threads.json').read_text()) if baseline else {}
                for number,folder in zip(numbers,directories):
                    paths=sorted(folder.glob('out*.jsonl'))
                    if (folder/'in.jsonl').exists():paths.append(folder/'in.jsonl')
                    for path in paths:
                        key=str(number)+'/'+path.name
                        summary={}
                        def initial(row):
                            value=row['event']
                            if value['type']=='client.ready':summary.update(value)
                            elif value['type']=='client.accepted':summary['receipt']=value
                            elif value['type'] in ('message.start','message.complete'):
                                summary['turn']=value
                                if value['type']=='message.start':summary['tools']=0
                            elif value['type']=='tool.complete':summary['tools']=summary.get('tools',0)+1
                        updated=read_file(path,cursors.get(key),initial if baseline else emit,number)
                        current=registry.get('thread-'+str(number),{}).get('out')
                        if baseline and summary and path.name==Path(current or '').name:
                            emit({'kind':'rail_event','observed_at':time.time(),'thread':number,
                                  'file':path.name,'identity':updated['identity'],'offset':updated['offset'],
                                  'event':{**summary,'type':'observer.baseline',
                                           'note':'Initial durable state read, not a new lifecycle event'}})
                        if cursors.get(key)!=updated:
                            cursors[key]=updated
                            emit({'kind':'rail_cursor','observed_at':time.time(),
                                  'key':key,'cursor':updated})
                baseline=False
                if list(numbers)!=last_scope:
                    last_scope=list(numbers)
                    emit({'kind':'rail_subscription','observed_at':time.time(),
                          'threads':last_scope,'transport':'inotify_durable_offsets'})
            ready=watch.wait(30)
            if not ready:
                emit({'kind':'stream_heartbeat','observed_at':time.time(),
                      'note':'Transport heartbeat, not a worker-state observation'})
    finally:watch.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,default=Path('/home/agent/.samcloud/rail-v3-prod'))
    scope=parser.add_mutually_exclusive_group(required=True)
    scope.add_argument('--thread',type=int,action='append')
    scope.add_argument('--all',action='store_true')
    parser.add_argument('--cursors-json',default='{}')
    # Linux refuses any single argument over 128 KiB (MAX_ARG_STRLEN); a busy seat's
    # cursor map passes that as JSON, so the server sends it deflated and base64-encoded.
    parser.add_argument('--cursors-zb64')
    parser.add_argument('--baseline-existing',action='store_true')
    args=parser.parse_args()
    cursors=(json.loads(zlib.decompress(base64.b64decode(args.cursors_zb64))) if args.cursors_zb64
             else json.loads(args.cursors_json))
    stream(args.root,args.thread,cursors,
           lambda row:print(json.dumps(row),flush=True),args.baseline_existing)
