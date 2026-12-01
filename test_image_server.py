import copy
import importlib.util
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from test_image_store import store, snapshot

spec = importlib.util.spec_from_file_location('image_observatory_test', Path(__file__).with_name('server.py'))
s = importlib.util.module_from_spec(spec); spec.loader.exec_module(s)
SETTING = {'name': 'images', 'service_id': 'host/image-service', 'resource_ids': ['host/gpu']}


class ImageServerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.old_state = s.STATE; s.STATE = Path(self.temp.name)
        self.addCleanup(setattr, s, 'STATE', self.old_state)
        s.DB = sqlite3.connect(':memory:', check_same_thread=False)
        s.DB.row_factory = sqlite3.Row
        s.DB.executescript('''CREATE TABLE events(id TEXT PRIMARY KEY,lane TEXT,at REAL,seen REAL,title TEXT,detail TEXT,ref TEXT);
            CREATE TABLE event_dimensions(event_id TEXT PRIMARY KEY,thread_id INTEGER,actor TEXT);
            CREATE TABLE state_projection(key TEXT PRIMARY KEY,value TEXT);''')
        s.HISTORY_DB = s.history_store.connect(':memory:')
        s.CURRENT.clear(); s.SOURCES.clear()

    def tearDown(self):
        s.DB.close(); s.HISTORY_DB.close(); s.HISTORY_DB = None

    def emit(self, data, at=100):
        s.image_stream_row(snapshot(data,at), 'queue:images', 'image-source', SETTING)

    def test_baseline_is_one_observation_not_invented_historical_completions(self):
        value = store(5)
        for job in value['jobs'].values(): job['state'] = 'complete'
        self.emit(value)
        state=s.CURRENT['queues']['image-source']
        self.assertEqual(state['counts']['complete'],5)
        self.assertEqual(state['queue_kind'],'image')
        self.assertNotIn('executions',state)
        rows=s.history_store.query(s.HISTORY_DB)['events']
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['kind'],'image_store_snapshot')
        self.assertIn('prior lifecycle not replayed',rows[0]['detail'])
        self.assertNotIn('PRIVATE',json.dumps(s.CURRENT))

    def test_state_change_uses_observation_time_and_explicit_service_resource(self):
        value=store(); self.emit(value)
        value['jobs']['job-0001'].update(state='running',lease_id='lease_exact',updated_at=999)
        row=snapshot(value,200);row['prompt']='PRIVATE_WIRE'
        s.image_stream_row(row,'queue:images','image-source',SETTING)
        events=s.history_store.query(s.HISTORY_DB,service='host/image-service',resource='host/gpu')['events']
        self.assertEqual(events[0]['at'],200)
        self.assertEqual(events[0]['kind'],'image_job_observed')
        self.assertEqual(events[0]['metadata']['job_id'],'job-0001')
        self.assertEqual(events[0]['metadata']['lease_id'],'lease_exact')
        self.assertNotIn('PRIVATE',json.dumps(events))
        before=len(events)
        value['jobs']['job-0001']['updated_at']=1000
        self.emit(value,201)
        self.assertEqual(len(s.history_store.query(s.HISTORY_DB)['events']),before)

    def test_coverage_loss_keeps_last_observation_without_claiming_empty_or_success(self):
        value=store();self.emit(value)
        before=copy.deepcopy(s.CURRENT['queues'])
        s.image_stream_row({'kind':'image_store_unavailable','observed_at':101,
                            'error_type':'PRIVATE error body'},'queue:images','image-source',SETTING)
        self.assertEqual(s.CURRENT['queues'],before)
        self.assertFalse(s.SOURCES['queue:images']['ok'])
        self.assertEqual(s.SOURCES['queue:images']['error'],'SourceUnavailable')
        self.assertNotIn('PRIVATE',json.dumps(s.SOURCES))
        s.image_stream_row({'kind':'image_store_heartbeat','available':False,'observed_at':102},
                           'queue:images','image-source',SETTING)
        self.assertFalse(s.SOURCES['queue:images']['ok'])
        self.assertEqual(s.CURRENT['queues']['image-source']['counts']['queued'],1)

    def test_heartbeat_without_a_baseline_is_not_zero_job_coverage(self):
        s.image_stream_row({'kind':'image_store_heartbeat','available':True,'observed_at':100},
                           'queue:images','image-source',SETTING)
        self.assertFalse(s.SOURCES['queue:images']['ok'])
        self.assertNotIn('queues',s.CURRENT)

    def test_instance_replacement_or_missing_jobs_is_explicit_unknown(self):
        for changed in ('store','rows','created_at'):
            with self.subTest(changed=changed):
                s.CURRENT.clear();self.emit(store(2))
                value=store(2)
                if changed=='store':value['store_id']='b'*32
                if changed=='rows':del value['jobs']['job-0001']
                if changed=='created_at':value['jobs']['job-0001']['created_at']=999
                with self.assertRaises(ValueError):self.emit(value,200)
                self.assertFalse(s.SOURCES['queue:images']['ok'])
                self.assertEqual(s.CURRENT['queues']['image-source']['counts']['total'],2)

    def test_image_reader_cannot_overwrite_a_model_source_or_inference_rows(self):
        s.queue_baseline({'event_cursor':0,'observed_at':1,'requests':[{
            'id':'call','state':'running','owner':'caller','grant_id':'grant','resource':'host/gpu'}]},
            'model-source','host/model-service')
        self.emit(store())
        self.assertEqual(s.CURRENT['queues']['model-source']['executions']['call']['state'],'running')
        with self.assertRaises(ValueError):s.image_snapshot(snapshot(store()),'model-source',SETTING)
        self.assertEqual(s.CURRENT['queues']['model-source']['queue_kind'],'model')

    def test_exact_observations_archive_and_replay_idempotently_without_request_data(self):
        value=store();self.emit(value)
        value['jobs']['job-0001'].update(state='complete',lease_id='lease_exact',output_file_id='file-0001')
        self.emit(value,200)
        path=s.STATE/'image-store-events.jsonl'
        self.assertNotIn('PRIVATE',path.read_text())
        db=s.history_store.connect(':memory:')
        try:
            s.history_store.import_archives(db,[path]);s.history_store.import_archives(db,[path])
            rows=s.history_store.query(db,resource='host/gpu')['events']
            self.assertEqual(len(rows),2)
            self.assertEqual(rows[0]['metadata']['output_file_id'],'file-0001')
        finally:db.close()

    def test_configuration_dispatch_keeps_existing_model_reader_and_marks_unknown_kind(self):
        with patch.object(s,'queue_events') as model,patch.object(s,'image_events') as image:
            s.queue_source({'name':'model'})
            s.queue_source({'name':'image','kind':'image-store'})
            self.assertEqual(model.call_count,1);self.assertEqual(image.call_count,1)
        s.queue_source({'name':'bad','kind':'unsupported'})
        self.assertFalse(s.SOURCES['queue:bad']['ok'])
        self.assertEqual(s.SOURCES['queue:bad']['queue_kind'],'unknown')


if __name__=='__main__':unittest.main()
