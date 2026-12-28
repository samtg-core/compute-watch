#!/usr/bin/env python3
"""Read committed queue metadata on filesystem notifications, never state polls.

Run over the existing service SSH route. Cursor replay is durable; an OS wake is
not itself a lifecycle event. Missing source/notification is an explicit error.
This observer neither imports the service nor writes its files.
"""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import select
import sqlite3
import time


FIELDS=('seq','kind','at','owner','resource','model','grant_id','execution_id',
        'state','reason','active_execution')


def read_events(path,after,limit=1000):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.row_factory=sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        return [dict(row) for row in db.execute(
            'SELECT '+','.join(FIELDS)+' FROM metadata_events WHERE seq>? ORDER BY seq LIMIT ?',
            (after,limit))]

def read_baseline(path):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.row_factory=sqlite3.Row
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        cursor=db.execute('SELECT COALESCE(MAX(seq),0) FROM metadata_events').fetchone()[0]
        # When a call reached its state. A journal without these columns still reads.
        columns={row[1] for row in db.execute('PRAGMA table_info(executions)')}
        times=''.join(',e.'+name for name in ('created','updated') if name in columns)
        requests=[dict(row) for row in db.execute('SELECT e.id,e.state,g.owner,g.id AS grant_id,g.resource,g.model'
            +times+' FROM executions e JOIN grants g ON e.grant_id=g.id')]
        db.rollback()
    return {'kind':'queue_baseline','observed_at':time.time(),'event_cursor':cursor,
            'requests':requests,'note':'Initial coherent state, not synthetic historical events'}


class CommitWatch:
    def __init__(self,path):
        if not hasattr(select,'kqueue'):
            raise RuntimeError('This source requires macOS/BSD kqueue; no polling fallback')
        self.fd=os.open(str(Path(path).with_suffix('.events-notify')),os.O_RDONLY|os.O_NOFOLLOW)
        if os.fstat(self.fd).st_mode & 0o077:
            os.close(self.fd)
            raise PermissionError('Private notification source required')
        self.queue=select.kqueue()
        change=select.kevent(self.fd,filter=select.KQ_FILTER_VNODE,
            flags=select.KQ_EV_ADD|select.KQ_EV_CLEAR,
            fflags=select.KQ_NOTE_WRITE|select.KQ_NOTE_DELETE|select.KQ_NOTE_RENAME)
        self.queue.control([change],0,0)

    def wait(self,seconds):
        events=self.queue.control(None,1,seconds)
        if any(e.fflags & (select.KQ_NOTE_DELETE|select.KQ_NOTE_RENAME) for e in events):
            raise RuntimeError('Notification source replaced; reconnect and replay cursor')
        return bool(events)

    def close(self):
        self.queue.close()
        os.close(self.fd)


def stream(path,after=0,until=None,emit=None):
    if emit is None:
        emit=lambda value:print(json.dumps(value),flush=True)
    watch=CommitWatch(path)  # arm before replay, avoiding replay-to-live race
    try:
        emit({'kind':'queue_event_stream','schema':1,'journal':str(path),
              'after':after,'observed_at':time.time(),'transport':'kqueue_committed_cursor'})
        emit(read_baseline(path))
        ready=True
        while until is None or time.time()<until:
            if ready:
                while True:
                    rows=read_events(path,after)
                    for row in rows:
                        emit({'kind':'queue_event','observed_at':time.time(),'event':row})
                        after=row['seq']
                    if len(rows)<1000:break
            remaining=None if until is None else max(0,until-time.time())
            ready=watch.wait(min(30,remaining) if remaining is not None else 30)
            if not ready:
                emit({'kind':'stream_heartbeat','observed_at':time.time(),'after':after,
                      'note':'Transport heartbeat only; no inference state inferred'})
    finally:
        watch.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--journal',required=True,type=Path)
    parser.add_argument('--after',type=int,default=0)
    parser.add_argument('--until',type=float)
    args=parser.parse_args()
    if args.after<0:parser.error('Nonnegative event cursor required')
    stream(args.journal,args.after,args.until)
