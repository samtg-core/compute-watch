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
now=time.time()
run={'id':'preview','title':'Synthetic preview','start':now-60,'end':now,'status':'UI fixture','results':'Not a real compute run','ref':'https://example.test/report'}
s.run_catalog=lambda:[run]
s.SOURCES.update({k:{'ok':True,'sample':now,'checked':now,'mode':'event_stream'} for k in ('plane','rail:example')})
s.SOURCES.update({k:{'ok':True,'sample':now,'checked':now} for k in ('resource:host-a/gpu','resource:host-b/gpu')})
s.SOURCES['queue:host-a']={'ok':True,'mode':'event_stream','checked':now,'source_id':'a','resource_ids':['host-a/gpu']}
s.SOURCES['history']={'ok':True,'state':'ready','checked':now,'sample':now}
s.CURRENT.update(resources={
 'host-a/gpu':{'id':'host-a/gpu','model':'Example 64 GiB host','last_stats':now,'utilisation':{'memory_used_mb':30000,'memory_total_mb':65536,'compute_pct':87},'leases':[{'id':'SYNTHETIC-L1','service_id':'host-a/model-service','memory_mb':40000}],'queue':[],'unsettled':[]},
 'host-b/gpu':{'id':'host-b/gpu','model':'Example 128 GiB host','last_stats':now,'utilisation':{'memory_used_mb':21000,'memory_total_mb':131072,'compute_pct':0},'leases':[],'queue':[],'unsettled':[]}},
 queues={'a':{'source_id':'a','service_id':'host-a/model-service','executions':{'call':{'state':'running','resource_id':'host-a/gpu'}}}},
 **{'example@1':{'seat':'example','thread':'thread-1','source':'rail:example','mode':'event_stream','turn_state':'synthetic turn open','receipt':'unknown','tools':11,'observed':now}})
for i,(lane,title,service,resource) in enumerate((('plane','Synthetic publication',None,None),
        ('agent','Synthetic tool completion',None,None),('model','Synthetic reservation','host-a/model-service','host-a/gpu'),
        ('model','Synthetic queued image','host-b/image-service','host-b/gpu'))):
    s.history_store.put(s.HISTORY_DB,dict(id='preview'+str(i),lane=lane,at=now-30+i,
       title=title,detail='UI TEST ONLY — no real request or resource claim',kind='event',
       metadata={'service_id':service,'resource_id':resource,'lease_id':'SYNTHETIC-'+str(i)}))
s.HISTORY_DB.commit()

original=s.snapshot
def snapshot():
    value=original();value['supervision']={'role':'UI TEST — SYNTHETIC DATA. No remote readers or compute.'};return value
s.snapshot=snapshot
print('Loopback synthetic preview :18846; test-only key is preview-only-not-a-real-credential',flush=True)
ThreadingHTTPServer(('127.0.0.1',18846),s.Handler).serve_forever()
