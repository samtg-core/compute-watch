"""Loopback-only synthetic UI fixture. No credentials or remote readers."""
import importlib.util
from pathlib import Path
import sqlite3
import time
from http.server import ThreadingHTTPServer

root=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('preview_server',root/'server.py')
s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s)
s.DB=sqlite3.connect(':memory:',check_same_thread=False);s.DB.row_factory=sqlite3.Row
s.DB.executescript('''CREATE TABLE events(id TEXT PRIMARY KEY,lane TEXT,at REAL,seen REAL,title TEXT,detail TEXT,ref TEXT);
CREATE TABLE event_dimensions(event_id TEXT PRIMARY KEY,thread_id INTEGER,actor TEXT);
CREATE TABLE state_projection(key TEXT PRIMARY KEY,value TEXT);''')
s.HISTORY_DB=s.history_store.connect(':memory:')
s.KEY='preview-only-not-a-real-credential';s.PORT=18846;s.PUBLIC='http://127.0.0.1:18846'
now=time.time();run=s.run_catalog()[0]
s.SOURCES.update({k:{'ok':True,'sample':now,'checked':now,'mode':'event_stream'}
                  for k in ('resource','host','queue','plane','rail:samcloud')})
s.SOURCES['history']={'ok':True,'state':'ready','checked':now,'sample':now}
s.CURRENT.update(resource={'last_stats':time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime(now)),'utilisation':{'memory_used_mb':30000,'memory_total_mb':65536,'compute_pct':87},
    'leases':[{'id':'SYNTHETIC-L1','service_id':'slice/model-service','memory_mb':17333}],
    'queue':[{'id':'SYNTHETIC-L2','service_id':'slice/image-service','memory_mb':24000}],
    'unsettled':[]},host={'pressure':'1','swap':'synthetic preview'},queue={'executions':{}},
    **{'samcloud@1783':{'seat':'samcloud','thread':'thread-1783','source':'rail:samcloud',
       'mode':'event_stream','turn_state':'synthetic turn open','receipt':'unknown','tools':11,'observed':now}})
for i,(lane,title,service) in enumerate((('plane','Synthetic publication',None),
        ('agent','Synthetic tool completion',None),('model','Synthetic Unity reservation','slice/unity-service'),
        ('model','Synthetic image job queued','slice/image-service'))):
    s.history_store.put(s.HISTORY_DB,dict(id='preview'+str(i),lane=lane,at=run['end']-60+i,
       title=title,detail='UI TEST ONLY — no real request or resource claim',kind='event',
       metadata={'service_id':service,'lease_id':'SYNTHETIC-'+str(i)}))
s.HISTORY_DB.commit()
original=s.snapshot
def snapshot():
    value=original();value['supervision']={'role':'UI TEST — SYNTHETIC DATA. No remote readers or compute.'};return value
s.snapshot=snapshot
print('Loopback synthetic preview :18846; test-only key is preview-only-not-a-real-credential',flush=True)
ThreadingHTTPServer(('127.0.0.1',18846),s.Handler).serve_forever()
