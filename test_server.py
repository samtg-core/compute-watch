import importlib.util
import json
import hashlib
import hmac
import sqlite3
import tempfile
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('observatory', __file__.replace('test_server.py', 'server.py'))
s = importlib.util.module_from_spec(spec)
spec.loader.exec_module(s)

class Tests(unittest.TestCase):
    def setUp(self):
        s.DB = sqlite3.connect(':memory:',check_same_thread=False)
        s.DB.row_factory = sqlite3.Row
        s.DB.execute('CREATE TABLE events(id TEXT PRIMARY KEY,lane TEXT,at REAL,seen REAL,title TEXT,detail TEXT,ref TEXT)')
        s.DB.execute('CREATE TABLE event_dimensions(event_id TEXT PRIMARY KEY,thread_id INTEGER,actor TEXT)')
        s.DB.execute('CREATE TABLE state_projection(key TEXT PRIMARY KEY,value TEXT)')
        s.CURRENT.clear()
        self.old_config=s.CONFIG
        s.CONFIG={'legacy_agent_log':'/example/watch.log','legacy_gateway':{'route':'example-host','path':'/example/model.log'}}
        self.addCleanup(setattr,s,'CONFIG',self.old_config)
        self.old_objects=s.OBJECTS
        s.OBJECTS=[('tickets',991),('tickets',992),('tasks',774),('tasks',775)]
        self.addCleanup(setattr,s,'OBJECTS',self.old_objects)

    def tearDown(self):
        s.DB.close()

    def test_browser_refresh_reads_current_leases_without_execution_history(self):
        executions = {'old': {'state': 'complete'}, 'live': {'state': 'running'}}
        queue = {'executions': executions}
        s.CURRENT.update(queues={'q': queue}, queue=queue,
                         resources={'gpu': {'leases': [{'id': 'lease1', 'status': 'active'}]}})
        for wall in (True, False):
            view = s.browser_snapshot(wall)['current']
            self.assertEqual(set(view['queues']['q']['executions']), {'live'})
            self.assertNotIn('queue', view)
            self.assertEqual(view['resources']['gpu']['leases'][0]['id'], 'lease1')
        s.CURRENT['resources']['gpu'] = {'leases': []}
        self.assertEqual(s.browser_snapshot(True)['current']['resources']['gpu']['leases'], [])
        self.assertIn('old', s.snapshot()['current']['queue']['executions'])

    def test_utc_dates(self):
        self.assertEqual(s.stamp('2026-10-16 22:00:00'), s.stamp('2026-10-16T22:00:00Z'))
        self.assertEqual(s.stamp('bad'), 0)

    def test_registry_nested_publication_metadata_omits_content(self):
        meta=s.plane_metadata('task.commented',{'target':'task:840','timestamp':123,
            'author':'WRONG OUTER','data':{'id':840,'comment_id':1923,'author':'hermes-creative',
                'thread_id':1777,'body':'PRIVATE','prompt':'PRIVATE'}})
        self.assertEqual(meta['title'],'hermes-creative · task 840 · commented')
        self.assertEqual(meta['ref'],'https://cloud.samtg.xyz/tasks/840')
        self.assertEqual(meta['thread_id'],1777)
        self.assertEqual(meta['source_at'],123)
        self.assertNotIn('PRIVATE',str(meta))
        self.assertNotIn('WRONG OUTER',str(meta))

    def test_health_report_is_a_service_heartbeat_without_invented_resource(self):
        meta=s.plane_metadata('health.reported',{'target':'obelisk/model-service',
            'data':{'status':200,'token':'PRIVATE'}})
        self.assertEqual(meta['metadata']['service_id'],'obelisk/model-service')
        self.assertIn('heartbeat',meta['title'])
        self.assertNotIn('resource_id',meta['metadata'])
        self.assertNotIn('PRIVATE',str(meta))

    def test_archive_reader_preserves_snapshot_while_ingestion_commits(self):
        with tempfile.TemporaryDirectory() as directory:
            db = s.history_store.connect(Path(directory)/'history.sqlite')
            with patch.object(s,'HISTORY_DB',db):
                try:
                    with s.history_reader() as reader:
                        self.assertIsNot(reader, db)
                        self.assertEqual(reader.execute('select count(*) from history').fetchone()[0],0)
                        s.history_store.put(db,dict(id='new',lane='plane',at=1,title='New event',detail=''))
                        db.commit()
                        self.assertEqual(reader.execute('select count(*) from history').fetchone()[0],0)
                    self.assertEqual(s.history_result({})['events'][0]['id'],'new')
                finally:
                    db.close()

    def test_resource_and_heartbeat_query_parameters_reach_history(self):
        s.HISTORY_DB=s.history_store.connect(':memory:')
        try:
            for ident,kind,resource in [('work','execution','obelisk/gpu-0'),('health','health.reported','obelisk/gpu-0'),('other','execution','slice/gpu-0')]:
                s.history_store.put(s.HISTORY_DB,dict(id=ident,lane='model',at=1,title='test',
                    detail='test',kind=kind,metadata={'resource_id':resource}))
            query={'start':['0'],'end':['2'],'resource':['obelisk/gpu-0']}
            self.assertEqual([e['id'] for e in s.history_result(query)['events']],['work'])
            self.assertEqual(len(s.history_result(dict(query,heartbeats=['1']))['events']),2)
        finally:
            s.HISTORY_DB.close();s.HISTORY_DB=None

    def test_resource_stats_do_not_refresh_the_feed_but_are_retained(self):
        s.HISTORY_DB=s.history_store.connect(':memory:')
        try:
            before=s.HISTORY_REVISION
            s.event('plane','registry/1',1,'resource.stats · stats','Registry publication',
                    kind='resource.stats',event_id='plane:registry/1')
            self.assertEqual(s.HISTORY_REVISION,before)
            s.event('model','registry/2',1,'svc · lease.granted','lease1',
                    kind='lease.granted',event_id='plane:registry/2')
            self.assertEqual(s.HISTORY_REVISION,before+1)
            query={'start':['0'],'end':['2']}
            self.assertEqual([e['id'] for e in s.history_result(query)['events']],['plane:registry/2'])
            self.assertEqual(len(s.history_result(dict(query,capacity=['1']))['events']),2)
        finally:
            s.HISTORY_DB.close();s.HISTORY_DB=None

    def test_doc_creator_and_missing_thread_are_not_guessed(self):
        meta=s.plane_metadata('doc.created',{'target':'doc:417','data':{'source':'hermes-creative'}})
        self.assertEqual(meta['title'],'hermes-creative · doc 417 · created')
        self.assertIsNone(meta['thread_id'])
        self.assertIsNone(meta['source_at'])
        self.assertEqual(meta['ref'],'https://cloud.samtg.xyz/docs/417')

    def test_unknown_target_cannot_create_external_link(self):
        meta=s.plane_metadata('service.changed',{'target':'https://evil.example','data':{}})
        self.assertIsNone(meta['ref'])

    def test_lease_event_keeps_service_and_ids_without_secrets(self):
        meta=s.plane_metadata('lease.queued',{'data':{'lease_id':'lease1',
            'resource_id':'host/gpu','service_id':'host/image-service','memory_mb':100,
            'prompt':'PRIVATE','service_token':'PRIVATE'}})
        self.assertEqual(meta['metadata']['lease_id'],'lease1')
        self.assertEqual(meta['metadata']['service_id'],'host/image-service')
        self.assertNotIn('PRIVATE',str(meta))

    def test_unity_reservation_is_not_called_model_residency(self):
        value={'leases':[{'id':'unity','service_id':'host/unity-service','memory_mb':100,
            'granted_at':time.time(),'status':'active'}], 'queue':[], 'unsettled':[],
            'expiry_policy':'hold','last_stats':time.time()}
        s.resource_row(dict(value,id='host/gpu'))
        self.assertIn('unity-service',s.snapshot()['events'][0]['title'])
        self.assertNotIn('residency',s.snapshot()['events'][0]['title'])
        self.assertEqual(s.CURRENT['resources']['host/gpu']['leases'][0]['service_id'],'host/unity-service')

    def test_poll_rows_are_capacity_ticks_and_a_previous_id_is_kept(self):
        s.HISTORY_DB=s.history_store.connect(':memory:')
        try:
            lease={'id':'L1','service_id':'host/model-service','memory_mb':100,
                   'granted_at':1,'status':'active'}
            s.resource_row({'id':'host/gpu','leases':[lease],'queue':[],'unsettled':[],'last_stats':1})
            s.resource_row({'id':'host/gpu','leases':[],'queue':[],'unsettled':[],'last_stats':2})
            kinds=[r['kind'] for r in s.HISTORY_DB.execute('SELECT kind FROM history ORDER BY kind')]
            self.assertEqual(kinds,['resource.absent','resource.observed'])
            self.assertEqual(s.history_result({'start':['0']})['events'],[])
            self.assertEqual(len(s.history_result({'start':['0'],'capacity':['1']})['events']),2)
        finally:
            s.HISTORY_DB.close();s.HISTORY_DB=None
        meta=s.plane_metadata('lease.rolled_over',{'data':{'lease_id':'L2','previous_id':'L1',
            'service_id':'host/model-service'}})
        self.assertEqual(meta['metadata']['previous_id'],'L1')

    def test_registry_mixed_lease_list_deduplicates_waiter_without_reservation_event(self):
        s.resource_row({'id':'host/gpu', 'leases':[
            {'id':'text','status':'active','service_id':'host/model-service','memory_mb':17},
            {'id':'image','status':'queued','service_id':'host/image-service','memory_mb':36}],
            'queue':[{'lease_id':'image','service_id':'host/image-service','memory_mb':36}]})
        row=s.CURRENT['resources']['host/gpu']
        self.assertEqual([x['id'] for x in row['leases']],['text'])
        self.assertEqual([x['id'] for x in row['queue']],['image'])
        self.assertEqual(row['queue'][0]['status'],'queued')
        self.assertEqual(row['unknown_leases'],[])
        self.assertEqual([e['title'] for e in s.snapshot()['events']],
                         ['host/model-service · reservation observed'])
        s.resource_row({'id':'host/gpu','leases':[
            {'id':'image','status':'active','service_id':'host/image-service','memory_mb':36}], 'queue':[]})
        self.assertTrue(any(e['title']=='host/image-service · reservation observed'
                            for e in s.snapshot()['events']))

    def test_exclusive_and_priority_reach_the_viewer(self):
        s.resource_row({'id':'host/gpu','leases':[
            {'id':'whole','status':'active','agent_id':'user:2','memory_mb':None,'exclusive':1,'priority':'normal'},
            {'id':'next','status':'queued','service_id':'host/model-service','memory_mb':None,'exclusive':1,'priority':'low'}],
            'queue':[]})
        row=s.CURRENT['resources']['host/gpu']
        self.assertEqual((row['leases'][0]['exclusive'],row['leases'][0]['priority']),(1,'normal'))
        self.assertEqual((row['queue'][0]['exclusive'],row['queue'][0]['priority']),(1,'low'))
        self.assertTrue(any('whole device reserved' in e['detail'] for e in s.snapshot()['events']))

    def test_unknown_status_and_unsettled_pointer_never_become_active(self):
        s.resource_row({'id':'host/gpu','leases':[
            {'id':'unknown','memory_mb':7}, {'id':'held','status':'expired','memory_mb':36}],
            'unsettled':[{'lease_id':'held','memory_mb':36}]})
        row=s.CURRENT['resources']['host/gpu']
        self.assertEqual(row['leases'],[])
        self.assertEqual([x['id'] for x in row['unknown_leases']],['unknown'])
        self.assertEqual([x['id'] for x in row['unsettled']],['held'])
        self.assertEqual(s.snapshot()['events'],[])

    def test_conflicting_registry_snapshot_refuses_without_replacing_prior(self):
        s.resource_row({'id':'host/gpu','leases':[{'id':'text','status':'active','memory_mb':17}]})
        previous=s.CURRENT['resources']['host/gpu']
        with self.assertRaises(ValueError):
            s.resource_row({'id':'host/gpu','leases':[{'id':'same','status':'active'}],
                            'queue':[{'lease_id':'same'}]})
        with self.assertRaises(ValueError):
            s.resource_row({'id':'host/gpu','leases':[{'id':'same','status':'active'},
                            {'id':'same','status':'queued'}]})
        with self.assertRaises(ValueError):
            s.resource_row({'id':'host/gpu','queue':[{}]})
        self.assertIs(s.CURRENT['resources']['host/gpu'],previous)

    def test_discovery_is_resource_agnostic_and_partial_failure_keeps_last_sample(self):
        s.CONFIG={'resource_types':['gpu','compute']}
        rows=[{'id':'new-host/metal','type':'gpu'},{'id':'another-host/gpu','type':'compute'},{'id':'headset/seat','type':'accelerator'}]
        def read(path):
            if path=='resources':return rows
            if path=='resources/new-host/metal':return dict(rows[0],last_stats=time.time(),leases=[])
            raise RuntimeError('unreachable')
        s.CURRENT['resources']={'another-host/gpu':{'id':'another-host/gpu','last_stats':1}}
        with patch.object(s,'api',side_effect=read):s.resource()
        self.assertEqual(set(s.CURRENT['resources']),{'new-host/metal','another-host/gpu'})
        self.assertEqual(s.CURRENT['resources']['another-host/gpu']['last_stats'],1)
        self.assertFalse(s.SOURCES['resource:another-host/gpu']['ok'])

    def test_two_journals_do_not_overwrite_each_other_or_share_service_attribution(self):
        s.HISTORY_DB=s.history_store.connect(':memory:')
        try:
            base={'kind':'execution','seq':1,'at':time.time(),'owner':'tester','state':'running','model':'text'}
            for source,host in [('a','host-a'),('b','host-b')]:
                s.queue_event({'event':dict(base,execution_id='call-'+source,grant_id='grant-'+source,resource=host+'/gpu')},source,host+'/model-service')
            self.assertEqual(set(s.CURRENT['queues']),{'a','b'})
            self.assertEqual(s.CURRENT['queues']['a']['executions']['call-a']['resource_id'],'host-a/gpu')
            rows=s.history_store.query(s.HISTORY_DB,resource='host-b/gpu')['events']
            self.assertEqual(rows[0]['service_id'],'host-b/model-service')
        finally:
            s.HISTORY_DB.close();s.HISTORY_DB=None

    def reader_fixture(self):
        setting={'kind':'model-service-reader','name':'host-a-service','route':'compute-host',
            'service_id':'host-a/model-service-next','resource_ids':['host-a/gpu-0'],
            'reader':'var/service/tools/service-read.py','tail':40,'interval':5,'timeout':3}
        def call(ident,turn,status,turn_state,attempt):
            return {'id':ident,'seq':turn,'attempt':attempt,'status':status,'turn_state':turn_state,
                'delivered':int(status=='complete'),'seat':'seat-'+str(turn),'model':'demo:lane-a',
                'purpose':'foreground','accepted':'2026-01-02T03:04:05+00:00','lease':'lease_'+str(turn),
                'grant':'g'+str(turn),'prompt':'PRIVATE'}
        document={'as_of':'2026-01-02T03:30:00+00:00','service':'host-a/model-service-next',
            'resource':'host-a/gpu-0','accepting':True,'totals':{'accepted':4},'claims':[],
            'calls':[call('a1',1,'complete','active',1),call('a2',1,'running','active',2),
                     call('b1',2,'queued','waiting',None),call('c1',3,'complete','held',1),
                     call('d1',4,'complete','done',1)]}
        s.SOURCES.pop('queue:host-a-service',None)
        self.addCleanup(s.SOURCES.pop,'queue:host-a-service',None)
        return setting,document

    def test_model_service_reader_poll_fills_the_queue_row_the_pages_render(self):
        setting,document=self.reader_fixture()
        with patch.object(s,'ssh',return_value=json.dumps(document)) as ssh:
            s.model_service_polls(setting,cycles=1)
        self.assertEqual(ssh.call_args.args,('compute-host','python3 -IBS var/service/tools/service-read.py --tail 40'))
        self.assertEqual(ssh.call_args.kwargs['timeout'],3)
        source=s.SOURCES['queue:host-a-service']
        self.assertEqual((source['ok'],source['sample'],source['queue_kind'],source['mode'],source['cadence']),
            (True,s.stamp('2026-01-02T03:30:00+00:00'),'model','poll',5))
        self.assertEqual((source['service_id'],source['resource_ids']),('host-a/model-service-next',['host-a/gpu-0']))
        self.assertNotIn('error',source)
        queue=s.CURRENT['queues'][source['source_id']]
        self.assertEqual({k:v['state'] for k,v in queue['executions'].items()},
            {'turn-1':'running','turn-2':'queued','turn-3':'held','turn-4':'complete'})
        for wall in (True,False):
            live=s.browser_snapshot(wall)['current']['queues'][source['source_id']]['executions']
            self.assertEqual(set(live),{'turn-1','turn-2','turn-3'})
        self.assertIn('turn-4',s.snapshot()['current']['queues'][source['source_id']]['executions'])
        self.assertNotIn('queue',s.CURRENT)  # the compatibility alias stays the journal's
        self.assertNotIn('PRIVATE',json.dumps(s.snapshot()['current']))
        saved=json.loads(s.DB.execute("SELECT value FROM state_projection WHERE key='queues'").fetchone()[0])
        self.assertEqual(saved[source['source_id']]['reader'],'model-service-reader')
        self.assertEqual(s.DB.execute('SELECT COUNT(*) FROM events').fetchone()[0],0)  # a sample invents no lifecycle

    def test_a_bounded_view_that_left_rows_out_marks_its_source_incomplete(self):
        setting,document=self.reader_fixture()
        view={'mode':'bounded','version':2,'complete':False,'fits':True,'folded':0,'omitted':{'calls':7,'turns':5,'images':1}}
        last={c['seq']:c for c in document['calls']}
        turns=[{'seq':n,'seat':c['seat'],'calls':9,'delivered':1,'turn_state':c['turn_state'],
                'latest':{'id':c['id'],'status':c['status']}} for n,c in sorted(last.items())]
        with patch.object(s,'ssh',return_value=json.dumps({**document,'view':view,'turns':turns})):
            s.model_service_polls(setting,cycles=1)
        source=s.SOURCES['queue:host-a-service']
        self.assertEqual((source['ok'],source['incomplete']),(True,{'calls':7,'turns':5,'images':1}))
        self.assertEqual(s.browser_snapshot(True)['attention']['judged']['queues_incomplete'],
            {'queue:host-a-service':{'calls':7,'turns':5,'images':1}})
        whole={**view,'complete':True,'omitted':{'calls':0,'turns':0,'images':0}}
        with patch.object(s,'ssh',return_value=json.dumps({**document,'view':whole,'turns':turns})):
            s.model_service_polls(setting,cycles=1)
        self.assertNotIn('incomplete',s.SOURCES['queue:host-a-service'])   # cleared by the next complete read
        # A view that could not fit at all: the source is not judged, and the last good rows stay.
        rows=dict(s.CURRENT['queues'][source['source_id']]['executions'])
        unfit={**document,'calls':[],'turns':[],'view':{**view,'fits':False,'omitted':{'calls':9,'turns':4,'images':0}}}
        with patch.object(s,'ssh',return_value=json.dumps(unfit)):
            s.model_service_polls(setting,cycles=1)
        after=s.SOURCES['queue:host-a-service']
        self.assertEqual((after['ok'],after['error']),(False,'reader view does not fit its limit'))
        self.assertEqual(s.CURRENT['queues'][source['source_id']]['executions'],rows)   # not emptied
        judged=s.browser_snapshot(True)['attention']['judged']
        self.assertIn('queue:host-a-service',judged['queues_unknown']);self.assertNotIn('queue:host-a-service',judged['queues'])

    def test_failed_reads_keep_the_last_good_rows_and_sample_but_lose_coverage(self):
        setting,document=self.reader_fixture()
        import subprocess
        with patch.object(s,'ssh',return_value=json.dumps(document)):
            s.model_service_polls(setting,cycles=1)
        good=dict(s.SOURCES['queue:host-a-service']);rows=dict(s.CURRENT['queues'][good['source_id']]['executions'])
        partial={k:v for k,v in document.items() if k!='calls'}
        for failure,error in ((subprocess.TimeoutExpired('sc-ssh',3),'TimeoutExpired'),
                (RuntimeError('SSH observation failed: PRIVATE'),'RuntimeError'),
                (OSError('PRIVATE'),'OSError'),
                ('Traceback (most recent call last):\n PRIVATE','reader output is not JSON'),
                (json.dumps(document)[:120],'reader output is not JSON'),
                ('','reader printed nothing'),
                (json.dumps(partial),'reader output has no call list'),
                (json.dumps({**document,'service':'host-b/model-service-next'}),'reader describes another service')):
            with self.subTest(error=error):
                how={'side_effect':failure} if isinstance(failure,Exception) else {'return_value':failure}
                with patch.object(s,'ssh',**how), patch('time.sleep'):
                    s.model_service_polls(setting,cycles=2)
                source=s.SOURCES['queue:host-a-service']
                self.assertEqual((source['ok'],source['error'],source['sample']),(False,error,good['sample']))
                self.assertGreaterEqual(source['checked'],good['checked'])
                self.assertEqual((source['queue_kind'],source['source_id'],source['resource_ids']),
                    ('model',good['source_id'],['host-a/gpu-0']))
                self.assertEqual(s.CURRENT['queues'][good['source_id']]['executions'],rows)
        with patch.object(s,'ssh',return_value=json.dumps({**document,'as_of':'2026-01-02T03:31:00+00:00','calls':[]})):
            s.model_service_polls(setting,cycles=1)
        source=s.SOURCES['queue:host-a-service']
        self.assertEqual((source['ok'],source['sample'],'error' in source),(True,good['sample']+60,False))
        self.assertEqual(s.CURRENT['queues'][good['source_id']]['executions'],{})

    def test_model_service_reader_reads_never_overlap_and_a_bad_source_setting_only_marks_itself(self):
        setting,document=self.reader_fixture()
        active=[];peak=[]
        def slow(*args,**kwargs):
            active.append(1);peak.append(len(active));time.sleep(0.01);active.pop()
            return json.dumps(document)
        with patch.object(s,'ssh',side_effect=slow) as ssh, patch.object(s.model_service_reader,'INTERVAL',(0,60,30)):
            started=time.time();s.model_service_polls({**setting,'interval':1,'timeout':1},cycles=2)
        self.assertEqual((ssh.call_count,max(peak)),(2,1))
        self.assertGreaterEqual(time.time()-started,1)  # the second read waited for its interval
        s.CURRENT['queues']['taken']={'queue_kind':'model','executions':{'e':{'state':'running'}}}
        with patch.object(s,'ssh',return_value=json.dumps(document)):
            s.model_service_polls({**setting,'source_id':'taken'},cycles=1)
        self.assertEqual(s.SOURCES['queue:host-a-service']['error'],'source identity already belongs to another reader')
        self.assertEqual(s.CURRENT['queues']['taken']['executions'],{'e':{'state':'running'}})
        with patch.object(s,'ssh') as ssh:
            s.queue_source({**setting,'tail':None})
        ssh.assert_not_called()
        self.assertEqual(s.SOURCES['queue:host-a-service'],{'ok':False,'checked':s.SOURCES['queue:host-a-service']['checked'],
            'queue_kind':'model','resource_ids':['host-a/gpu-0'],'error':'tail required'})

    def test_a_hung_transport_is_stopped_at_the_timeout_and_a_real_reply_is_read(self):
        setting,document=self.reader_fixture()
        with tempfile.TemporaryDirectory() as folder:
            helper=Path(folder)/'samcloud/bin/sc-ssh';helper.parent.mkdir(parents=True)
            reply=Path(folder)/'reply.json';reply.write_text(json.dumps(document))
            with patch.object(s,'ROOT',Path(folder)):
                helper.write_text('#!/bin/sh\nexec sleep 30\n');helper.chmod(0o700)
                started=time.time()
                s.model_service_polls({**setting,'timeout':1},cycles=1)
                self.assertLess(time.time()-started,10)
                self.assertEqual((s.SOURCES['queue:host-a-service']['ok'],s.SOURCES['queue:host-a-service']['error']),(False,'TimeoutExpired'))
                helper.write_text('#!/bin/sh\necho "$1" > "$0.args"\nexec cat '+str(reply)+'\n')
                s.model_service_polls({**setting,'timeout':1},cycles=1)
                self.assertTrue(s.SOURCES['queue:host-a-service']['ok'])
                self.assertEqual(Path(str(helper)+'.args').read_text(),
                    'compute-host -- python3 -IBS var/service/tools/service-read.py --tail 40\n')
                helper.write_text('#!/bin/sh\nexit 255\n')
                s.model_service_polls({**setting,'timeout':1},cycles=1)
                self.assertEqual((s.SOURCES['queue:host-a-service']['ok'],s.SOURCES['queue:host-a-service']['error']),(False,'RuntimeError'))

    def test_without_a_model_service_reader_the_queue_sources_start_as_before(self):
        journal={'name':'host-a','route':'compute-host','journal':'/abs/queue.sqlite','service_id':'host-a/model-service','resource_ids':['host-a/gpu-0']}
        image={'kind':'image-store','name':'host-a-images','route':'compute-host','store':'/abs/jobs.json','service_id':'host-a/image-service','resource_ids':['host-a/gpu-0']}
        with patch.object(s,'queue_events') as journals, patch.object(s,'image_events') as images, \
             patch.object(s,'model_service_polls') as polls, patch.object(s,'ssh') as ssh:
            s.queue_source(journal);s.queue_source(image)
            journals.assert_called_once_with(journal);images.assert_called_once_with(image)
            polls.assert_not_called();ssh.assert_not_called()
            s.queue_source({'kind':'mystery','name':'odd','resource_ids':['r']})
        self.addCleanup(s.SOURCES.pop,'queue:odd',None)
        self.assertEqual({k:v for k,v in s.SOURCES['queue:odd'].items() if k!='checked'},
            {'ok':False,'queue_kind':'unknown','resource_ids':['r'],'error':'ValueError'})
        # A journal queue's browser rows keep the journal's three live states only.
        s.CURRENT['queues']={'q':{'queue_kind':'model','executions':{k:{'state':k} for k in ('queued','running','uncertain','held','complete')}}}
        self.assertEqual(set(s.browser_snapshot(True)['current']['queues']['q']['executions']),{'queued','running','uncertain'})
        self.assertEqual(s.ssh.__defaults__,(12,None))

    def test_two_host_lanes_keep_their_own_samples_and_legacy_host_still_works(self):
        s.CONFIG={'host':{'route':'slice-core','path':'/a/host.jsonl','resource_ids':['slice/gpu-0']},
                  'hosts':[{'name':'obelisk','route':'obelisk-services','path':'/b/host.jsonl','resource_ids':['obelisk/gpu-0']}]}
        self.assertEqual([n for n,_ in s.host_configs()],['host','host:obelisk'])
        def sample(pressure,swap):
            return json.dumps({'kind':'host_sample','utc':'2026-11-10T21:00:00+00:00',
                'memory_pressure_level':{'text':pressure+'\n'},'swap':{'text':swap},'load_average':[1,1,1],'boot_id':{'text':'b'}})
        logs={'slice-core':sample('1','vm.swapusage: total = 0.00M  used = 0.00M  free = 0.00M'),
              'obelisk-services':'not json\n'+sample('2','vm.swapusage: total = 2048.00M  used = 1536.25M  free = 511.75M')}
        with patch.object(s,'ssh',side_effect=lambda route,command:logs[route]):
            for name,setting in s.host_configs():s.host(setting,name)
        self.assertEqual(set(s.CURRENT['hosts']),{'host','host:obelisk'})
        self.assertEqual(s.CURRENT['hosts']['host:obelisk']['pressure'],'2')
        self.assertEqual(s.CURRENT['hosts']['host:obelisk']['resource_ids'],['obelisk/gpu-0'])
        self.assertIn('used = 1536.25M',s.CURRENT['hosts']['host:obelisk']['swap'])
        self.assertEqual(s.CURRENT['host']['resource_ids'],['slice/gpu-0'])
        with patch.object(s,'ssh',return_value='{"kind":"power_sample"}'):
            with self.assertRaises(RuntimeError):s.host(s.CONFIG['hosts'][0],'host:obelisk')
        self.assertEqual(s.CURRENT['hosts']['host:obelisk']['pressure'],'2')

    def test_history_endpoint_parameters_are_bounded(self):
        s.HISTORY_DB=s.history_store.connect(':memory:')
        try:
            for params in ({'start':['nan']},{'limit':['2001']},{'before':['{}']}):
                with self.assertRaises(ValueError):s.history_result(params)
            result=s.history_result({'start':['0'],'end':['1']})
            self.assertEqual(result['events'],[])
        finally:
            s.HISTORY_DB.close();s.HISTORY_DB=None

    def test_unsettled_summary_lease_id_is_preserved(self):
        value={'leases':[], 'queue':[], 'unsettled':[{'lease_id':'held-exact',
            'service_id':'host/model-service','memory_mb':5700,
            'expired_at':'2026-10-24T09:20:30Z'}]}
        s.resource_row(dict(value,id='host/gpu'))
        row=s.CURRENT['resources']['host/gpu']['unsettled'][0]
        self.assertEqual(row['id'],'held-exact')
        self.assertEqual(row['lease_id'],'held-exact')
        self.assertEqual(row['expired_at'],'2026-10-24T09:20:30Z')
        self.assertIsNone(row['status'])  # summary omits wire status

    def test_deduplicates(self):
        for _ in range(3): s.event('plane','1',time.time(),'test','detail')
        self.assertEqual(len(s.snapshot()['events']), 1)

    def test_committed_queue_events_are_idempotent_and_omit_extra_content(self):
        row={'kind':'queue_event','event':{'seq':7,'kind':'execution','at':time.time(),
             'owner':'creative','state':'running','model':'text','grant_id':'grant',
             'execution_id':'execution','resource':'host/gpu','reason':None,'prompt':'PRIVATE'}}
        s.queue_event(row,'source');s.queue_event(row,'source')
        rows=s.snapshot()['events']
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['lane'],'model')
        self.assertNotIn('PRIVATE',str(rows))
        self.assertIn('event 7',rows[0]['detail'])
        with patch.object(s,'event') as emit:
            s.queue_event(row,'other-source')
        self.assertEqual(emit.call_args.kwargs['metadata']['resource_id'],'host/gpu')

    def test_rail_state_is_folded_from_events_and_thread_is_filterable(self):
        base={'kind':'rail_event','observed_at':time.time(),'thread':1789,
              'file':'out1.jsonl','identity':'device:inode'}
        s.rail_event({**base,'offset':1,'event':{'type':'message.start'}},'producer')
        s.rail_event({**base,'offset':2,'event':{'type':'tool.complete','tool_id':'t'}},'producer')
        s.rail_event({**base,'offset':3,'event':{'type':'message.complete','status':'complete'}},'producer')
        current=s.CURRENT['producer@1789']
        self.assertEqual(current['turn_state'],'turn complete')
        self.assertEqual(current['tools'],1)
        self.assertIsNone(current['alive'])  # event activity is not process health
        self.assertEqual({r['thread_id'] for r in s.snapshot()['events']},{1789})
        s.rail_event({**base,'offset':2,'event':{'type':'tool.complete','tool_id':'t'}},'producer')
        self.assertEqual(current['turn_state'],'turn complete')
        self.assertEqual(current['tools'],1)  # replay cannot double-count or regress state

    def test_rail_errors_in_a_row_are_counted_and_the_wall_gets_derived_states(self):
        base={'kind':'rail_event','observed_at':time.time(),'thread':2615,'file':'out1.jsonl','identity':'d:i'}
        for n,status in enumerate(('error','error','error'),1):
            s.rail_event({**base,'offset':n,'event':{'type':'message.complete','status':status}},'producer')
        self.assertEqual(s.CURRENT['producer@2615']['errors_in_a_row'],3)
        s.SOURCES['rail:producer']={'ok':True,'checked':time.time()}
        self.addCleanup(s.SOURCES.pop,'rail:producer',None)
        for wall in (True,False):
            states=s.browser_snapshot(wall)['attention']['states']
            self.assertEqual([(x['kind'],x['seat'],x['count'],x['last_error_s']<5) for x in states],[('turns_ending_in_error','producer',3,True)])
        s.rail_event({**base,'offset':4,'event':{'type':'message.complete','status':'complete'}},'producer')
        self.assertEqual(s.CURRENT['producer@2615']['errors_in_a_row'],0)   # a good turn clears the run
        self.assertEqual(s.snapshot()['attention']['states'],[])

    def test_service_replay_cannot_regress_a_completed_execution(self):
        value={'kind':'execution','execution_id':'call','grant_id':'grant','owner':'creative',
               'model':'text','at':time.time(),'reason':None}
        s.queue_event({'event':{**value,'seq':2,'state':'complete'}},'source')
        s.queue_event({'event':{**value,'seq':1,'state':'running'}},'source')
        self.assertEqual(s.CURRENT['queue']['executions']['call']['state'],'complete')

    def test_queue_events_do_not_save_the_projection_one_by_one(self):
        s.DB.execute('CREATE TABLE stream_cursors(source TEXT PRIMARY KEY,cursor INTEGER NOT NULL)')
        s.PENDING_QUEUE_CURSORS.clear()
        self.addCleanup(s.PENDING_QUEUE_CURSORS.clear)
        tick={'kind':'capacity','at':time.time(),'state':'available','reason':None}
        with patch.object(s,'save_projection',wraps=s.save_projection) as saved:
            for seq in range(1,51):
                s.queue_event({'event':{**tick,'seq':seq}},'source')
                s.PENDING_QUEUE_CURSORS['journal']=seq  # as queue_events() records it
            self.assertEqual(saved.call_count,0)
            self.assertEqual(s.DB.execute('SELECT count(*) FROM stream_cursors').fetchone()[0],0)
            self.assertEqual(s.checkpoint_queues(),1)
            self.assertEqual(saved.call_count,1)
        self.assertEqual(s.DB.execute('SELECT cursor FROM stream_cursors WHERE source=?',('journal',)).fetchone()[0],50)
        stored=json.loads(s.DB.execute("SELECT value FROM state_projection WHERE key='queues'").fetchone()[0])
        self.assertEqual(stored['source']['last_event_seq'],50)  # cursor and projection agree
        self.assertEqual(s.checkpoint_queues(),0)  # nothing pending, nothing written

    def test_a_backlog_of_old_capacity_ticks_does_not_fill_the_live_cards(self):
        s.event('plane','now',time.time(),'current','detail')
        old={'kind':'capacity','state':'available','reason':None}
        for seq in range(1,30):
            s.queue_event({'event':{**old,'seq':seq,'at':time.time()-10*86400}},'source')
        s.queue_event({'event':{**old,'seq':30,'at':time.time()}},'source')
        s.queue_event({'event':{'kind':'execution','execution_id':'call','grant_id':'g','owner':'creative',
            'model':'text','reason':None,'state':'complete','seq':31,'at':time.time()-10*86400}},'source')
        ids={row['id'] for row in s.snapshot()['events']}
        self.assertEqual(ids,{'plane:now','model:queue/source/30'})  # the old call is history only
        self.assertEqual(s.CURRENT['queues']['source']['last_event_seq'],31)  # every event is still folded

    def test_a_baseline_does_not_reload_every_finished_call(self):
        keep=s.QUEUE_FINISHED_KEPT
        requests=[{'id':f'done-{n}','state':'complete','owner':'creative','grant_id':'g'} for n in range(5*keep)]
        requests+=[{'id':'live','state':'running','owner':'creative','grant_id':'g'}]
        s.queue_baseline({'event_cursor':9,'observed_at':time.time(),'requests':requests},'source')
        calls=s.CURRENT['queues']['source']['executions']
        self.assertEqual(len(calls),keep+1)
        self.assertEqual(calls['live']['state'],'running')
        self.assertIn(f'done-{5*keep-1}',calls)  # the last listed are kept
        self.assertNotIn('done-0',calls)

    def test_journal_calls_keep_the_time_they_reached_their_state(self):
        call={'owner':'creative','grant_id':'g','resource':'host/gpu','model':'text','created':10.0,'updated':20.0}
        s.queue_baseline({'event_cursor':1,'observed_at':30.0,'requests':[
            {'id':'waiting','state':'queued',**call},{'id':'lost','state':'uncertain',**call},
            {'id':'old','state':'queued','owner':'creative','grant_id':'g'}]},'source')
        calls=s.CURRENT['queues']['source']['executions']
        self.assertEqual([calls[k]['state_at'] for k in ('waiting','lost','old')],[10.0,20.0,None])
        s.queue_event({'event':{'kind':'execution','execution_id':'waiting','grant_id':'g','owner':'creative','model':'text',
            'resource':'host/gpu','reason':None,'state':'uncertain','seq':2,'at':40.0}},'source')
        self.assertEqual((calls['waiting']['state'],calls['waiting']['state_at']),('uncertain',40.0))
        again={'kind':'execution','execution_id':'waiting','grant_id':'g','owner':'creative','model':'text','resource':'host/gpu','reason':None}
        s.queue_event({'event':{**again,'state':'uncertain','seq':3,'at':50.0}},'source')
        self.assertEqual((calls['waiting']['seq'],calls['waiting']['state_at']),(3,40.0))  # same state: its clock runs on
        s.queue_event({'event':{**again,'state':'complete','seq':4,'at':60.0}},'source')
        self.assertEqual(calls['waiting']['state_at'],60.0)

    def test_a_failed_checkpoint_keeps_its_cursors_pending(self):
        s.PENDING_QUEUE_CURSORS.clear()
        self.addCleanup(s.PENDING_QUEUE_CURSORS.clear)
        s.PENDING_QUEUE_CURSORS.update(a=5,b=9)
        with self.assertRaises(sqlite3.Error):  # no stream_cursors table: the write fails
            s.checkpoint_queues()
        self.assertEqual(s.PENDING_QUEUE_CURSORS,{'a':5,'b':9})
        s.DB.execute('CREATE TABLE stream_cursors(source TEXT PRIMARY KEY,cursor INTEGER NOT NULL)')
        self.assertEqual(s.checkpoint_queues(),2)
        self.assertEqual(dict(s.DB.execute('SELECT source,cursor FROM stream_cursors').fetchall()),{'a':5,'b':9})

    def test_finished_calls_leave_the_live_map_and_a_replay_cannot_revive_one(self):
        value={'kind':'execution','grant_id':'grant','owner':'creative','model':'text',
               'at':time.time(),'reason':None}
        keep=s.QUEUE_FINISHED_KEPT
        s.queue_event({'event':{**value,'seq':1,'execution_id':'live','state':'running'}},'source')
        s.queue_event({'event':{**value,'seq':2,'execution_id':'waiting','state':'queued'}},'source')
        for n in range(3*keep):
            s.queue_event({'event':{**value,'seq':10+n,'execution_id':f'done-{n}','state':'complete'}},'source')
        calls=s.CURRENT['queues']['source']['executions']
        self.assertLessEqual(len(calls),2*keep)
        self.assertEqual(calls['live']['state'],'running')    # open calls are never dropped
        self.assertEqual(calls['waiting']['state'],'queued')
        self.assertIn(f'done-{3*keep-1}',calls)               # the newest finished calls stay
        self.assertNotIn('done-0',calls)
        s.queue_event({'event':{**value,'seq':9,'execution_id':'done-0','state':'running'}},'source')
        self.assertNotIn('done-0',calls)                      # an old event is a replay, not a new call
        s.queue_event({'event':{**value,'seq':10+3*keep,'execution_id':'new','state':'running'}},'source')
        self.assertEqual(calls['new']['state'],'running')

    def test_utilisation_joins_lease_history_to_the_live_registry_without_guessing(self):
        old=s.HISTORY_DB
        s.HISTORY_DB=s.history_store.connect(':memory:')
        self.addCleanup(setattr,s,'HISTORY_DB',old)
        now=time.time()
        for n,(kind,at,lease) in enumerate((('lease.granted',now-3600,'held'),('lease.granted',now-3600,'gone'))):
            s.history_store.put(s.HISTORY_DB,dict(id=f'p:{n}',lane='model',at=at,title='t',detail='d',kind=kind,
                metadata={'lease_id':lease,'resource_id':'host/gpu','service_id':'host/model-service','memory_mb':1024}))
        s.CURRENT['resources']={'host/gpu':{'device_id':'host','utilisation':{'memory_total_mb':8192},
                                            'leases':[{'id':'held','status':'active'}]},
                                'idle/gpu':{'device_id':'idle','utilisation':{},'leases':[]}}
        s.SOURCES.update({'resource:host/gpu':{'ok':True,'checked':now},'resource:idle/gpu':{'ok':False,'checked':now}})
        self.addCleanup(s.SOURCES.pop,'resource:host/gpu',None);self.addCleanup(s.SOURCES.pop,'resource:idle/gpu',None)
        result=s.utilisation_result({'start':[str(now-7200)],'end':[str(now)],'buckets':['2']})
        rows={r['resource_id']:r for r in result['resources']}
        self.assertEqual(rows['host/gpu']['memory_total_mb'],8192)
        self.assertEqual(rows['host/gpu']['reserved'][1],1024.0)   # only the lease the registry still lists
        self.assertEqual(rows['host/gpu']['unknown'][1],1024.0)    # the other is unknown, not held and not free
        self.assertTrue(rows['host/gpu']['registry_fresh'])
        self.assertIsNone(rows['idle/gpu']['memory_total_mb'])     # a device with no lease still has a track
        self.assertFalse(rows['idle/gpu']['registry_fresh'])
        # A stale registry read can't vouch for an open lease.
        s.SOURCES['resource:host/gpu']={'ok':True,'checked':now-600}
        stale=s.utilisation_result({'start':[str(now-7200)],'end':[str(now)],'buckets':['2']})
        self.assertEqual(stale['resources'][0]['reserved'][1],0.0)
        self.assertEqual(stale['resources'][0]['unknown'][1],2048.0)
        with self.assertRaises(ValueError):s.utilisation_result({'start':['9'],'end':['3']})

    def test_authenticated_sse_pushes_on_commit_without_browser_polling(self):
        from urllib.request import Request,urlopen
        from urllib.error import HTTPError
        from http.server import ThreadingHTTPServer
        closed=threading.Event()
        class Handler(s.Handler):
            def do_GET(self):
                try:super().do_GET()
                finally:closed.set()
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        server.daemon_threads=True
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        url='http://127.0.0.1:'+str(server.server_port)+'/api/stream'
        token=hmac.new(s.KEY.encode(),b'viewer-cookie-v1',hashlib.sha256).hexdigest()
        try:
            with self.assertRaises(HTTPError) as error:urlopen(url,timeout=2)
            self.assertEqual(error.exception.code,401)
            error.exception.close()
            closed.clear()
            with urlopen(Request(url,headers={'Cookie':'viewer='+token}),timeout=2) as response:
                self.assertEqual(response.readline(),b'event: state\n')
                self.assertTrue(response.readline().startswith(b'data: '))
                self.assertEqual(response.readline(),b'\n')
                s.event('model','pushed',time.time(),'pushed','commit-driven')
                self.assertEqual(response.readline(),b'event: state\n')
                state=json.loads(response.readline()[6:])
                self.assertTrue(any(r['id']=='model:pushed' for r in state['events']))
        finally:
            # Finish the streaming handler while its DB still exists. Closing
            # a browser need not wake the server until the next pushed write.
            for i in range(5):
                s.event('model','disconnect-'+str(i),time.time(),'disconnect','test')
                if closed.wait(.1):break
            self.assertTrue(closed.is_set())
            server.shutdown();server.server_close()

    def test_leases_not_inference(self):
        value={'leases':[{'id':'lease1','memory_mb':100,'granted_at':time.time(),'status':'active'}], 'last_stats':'2026-10-16T22:00:00Z'}
        s.resource_row(dict(value,id='host/gpu')); s.resource_row(dict(value,id='host/gpu'))
        events=s.snapshot()['events']
        self.assertEqual(len(events),1)
        self.assertIn('not an inference admission',events[0]['detail'])

    def test_prompt_content_not_retained(self):
        now=s.dt.datetime.now(s.ZoneInfo('Australia/Melbourne')).strftime('%Y-%m-%d %H:%M:%S,001')
        log=f'{now} [x] INFO: Ollama prompt: 50000 tokens SECRET USER TEXT\n{now} [x] INFO: random SECRET\n'
        with patch.object(s,'ssh',return_value=log): s.model_log()
        rows=s.snapshot()['events']
        self.assertEqual(len(rows),1)
        self.assertNotIn('SECRET',str(rows))
        self.assertIn('50000',rows[0]['detail'])

    def test_comment_body_omitted(self):
        row={'thread_id':1787,'comments':[{'id':1,'author':'sam','created_at':time.time(),'body':'PRIVATE MESSAGE'}]}
        with patch.object(s,'api',return_value=row): s.plane()
        self.assertNotIn('PRIVATE MESSAGE',str(s.snapshot()))

    def test_bounded_history(self):
        s.DB.execute('INSERT INTO events VALUES(?,?,?,?,?,?,?)',('old','plane',1,1,'x','x',None))
        s.event('plane','new',time.time(),'x','x')
        self.assertEqual(len(s.snapshot()['events']),1)

    def test_busy_model_lane_does_not_hide_plane(self):
        now=time.time()
        s.event('plane','ticket',now-1000,'Ticket created','publication')
        for i in range(300):
            s.event('model',str(i),now+i,'Model event','metadata')
        rows=s.snapshot()['events']
        self.assertEqual(sum(r['lane']=='plane' for r in rows),1)
        self.assertEqual(sum(r['lane']=='model' for r in rows),240)

    def test_both_new_tickets_in_scope(self):
        self.assertIn(('tickets',991),s.OBJECTS)
        self.assertIn(('tickets',992),s.OBJECTS)

    def test_family_followup_publications_are_visible_without_content(self):
        def read(path):
            if path not in ('tasks/774', 'tasks/775'):
                return {'comments': []}
            return {'thread_id':1778, 'comments':[{
                'id':int(path.split('/')[1]), 'author':'hermes-assistant',
                'created_at':time.time(), 'body':'PRIVATE FAMILY CONTENT'}]}
        with patch.object(s,'api',side_effect=read):
            s.plane(); s.plane()
        rows=s.snapshot()['events']
        self.assertEqual(len(rows),2)
        self.assertEqual({r['ref'] for r in rows}, {
            'https://cloud.samtg.xyz/tasks/774', 'https://cloud.samtg.xyz/tasks/775'})
        self.assertNotIn('PRIVATE FAMILY CONTENT',str(rows))

    def test_completed_turn_does_not_inherit_streaming_receipt(self):
        row={'seat':'assistant','observed_at':time.time(),'key':'thread-1',
             'last_receipt':{'status':'streaming'},'last_event_seq':42,
             'turn':{'type':'message.complete','status':'complete'}}
        with patch.object(s,'tail',return_value=json.dumps(row)): s.agents()
        self.assertEqual(s.CURRENT['assistant']['turn_state'],'turn complete')
        self.assertEqual(s.CURRENT['assistant']['receipt'],'streaming')
        self.assertIn('turn complete',s.snapshot()['events'][0]['title'])

    def test_open_turn_does_not_claim_active_inference(self):
        row={'seat':'assistant','observed_at':time.time(),
             'turn':{'type':'message.start'}}
        with patch.object(s,'tail',return_value=json.dumps(row)): s.agents()
        self.assertEqual(s.CURRENT['assistant']['turn_state'],'turn open (inference state unknown)')

    def test_client_timeout_is_distinct_from_failed_turn_and_deduplicated(self):
        row={'seat':'creative','plane':'same','key':'thread-1788','observed_at':time.time(),
             'turn':{'type':'message.start'},'last_stale_stream':{
                 'at':time.time(),'silent_seconds':1200,'threshold_seconds':1200}}
        with patch.object(s,'tail',return_value=json.dumps(row)):
            s.agents(); s.agents()
        events=[e for e in s.snapshot()['events'] if 'watchdog' in e['title']]
        self.assertEqual(len(events),1)
        self.assertIn('logical job outcome unknown',events[0]['detail'])
        self.assertEqual(s.CURRENT['creative']['turn_state'],'turn open (inference state unknown)')

    def test_turn_error_text_is_not_exposed(self):
        row={'seat':'assistant','observed_at':time.time(),
             'turn':{'type':'message.complete','error':'PRIVATE'}}
        with patch.object(s,'tail',return_value=json.dumps(row)): s.agents()
        self.assertEqual(s.CURRENT['assistant']['turn_state'],'turn ended with error')
        self.assertNotIn('PRIVATE',str(s.snapshot()))

    def test_load_and_disconnect_are_observations_not_job_outcomes(self):
        now=s.dt.datetime.now(s.ZoneInfo('Australia/Melbourne')).strftime('%Y-%m-%d %H:%M:%S,001')
        lines=[
            'Loading qwen3.5:35b-a3b-coding-nvfp4 into Ollama (keep_alive=300)...',
            'Auto-load failed for qwen3.5:35b-a3b-coding-nvfp4: timed out',
            'Client disconnected during stream for qwen3.8:27b-mlx',
            'Auto-load failed for another-model: PRIVATE exception body',
        ]
        with patch.object(s,'ssh',return_value='\n'.join(f'{now} [x] ERROR: {line}' for line in lines)):
            s.model_log(); s.model_log()
        rows=s.snapshot()['events']
        self.assertEqual(len(rows),4)
        self.assertNotIn('PRIVATE',str(rows))
        self.assertTrue(any('residency not confirmed' in r['detail'] for r in rows))
        self.assertTrue(any('job outcome not established' in r['detail'] for r in rows))
        self.assertTrue(any('timed out' in r['detail'] for r in rows))

if __name__=='__main__': unittest.main()
