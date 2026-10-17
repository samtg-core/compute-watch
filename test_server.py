import importlib.util
import json
import sqlite3
import time
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('observatory', __file__.replace('test_server.py', 'server.py'))
s = importlib.util.module_from_spec(spec)
spec.loader.exec_module(s)

class Tests(unittest.TestCase):
    def setUp(self):
        s.DB = sqlite3.connect(':memory:')
        s.DB.row_factory = sqlite3.Row
        s.DB.execute('CREATE TABLE events(id TEXT PRIMARY KEY,lane TEXT,at REAL,seen REAL,title TEXT,detail TEXT,ref TEXT)')
        s.CURRENT.clear()

    def tearDown(self):
        s.DB.close()

    def test_utc_dates(self):
        self.assertEqual(s.stamp('2026-10-16 22:00:00'), s.stamp('2026-10-16T22:00:00Z'))
        self.assertEqual(s.stamp('bad'), 0)

    def test_deduplicates(self):
        for _ in range(3): s.event('plane','1',time.time(),'test','detail')
        self.assertEqual(len(s.snapshot()['events']), 1)

    def test_leases_not_inference(self):
        value={'leases':[{'id':'lease1','memory_mb':100,'granted_at':time.time(),'status':'active'}], 'last_stats':'2026-10-16T22:00:00Z'}
        with patch.object(s, 'api', return_value=value): s.resource(); s.resource()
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
