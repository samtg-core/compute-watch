import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec=importlib.util.spec_from_file_location('metadata_history',Path(__file__).with_name('history.py'))
h=importlib.util.module_from_spec(spec);spec.loader.exec_module(h)


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.db=h.connect(':memory:')

    def tearDown(self):
        self.db.close()

    def put(self,ident,lane='model',at=1,kind='execution',**meta):
        h.put(self.db,dict(id=ident,lane=lane,at=at,title='safe',detail='metadata',kind=kind,metadata=meta))

    def test_old_publication_survives_capacity_churn(self):
        self.put('publication','plane',at=1)
        for i in range(4100):self.put(str(i),at=i+2,kind='capacity')
        result=h.query(self.db,end=5000)
        self.assertEqual([x['id'] for x in result['events']],['publication'])
        self.assertEqual(result['coverage']['indexed_events'],4101)
        self.assertTrue(h.query(self.db,end=5000,capacity=True)['more'])

    def test_registry_resource_stats_are_capacity_ticks_retained_behind_the_feed(self):
        self.put('lease','model',at=1,kind='lease.granted',resource_id='obelisk/gpu-0')
        for i in range(5):self.put('stats'+str(i),'plane',at=i+2,kind='resource.stats',resource_id='obelisk/gpu-0')
        result=h.query(self.db,end=10)
        self.assertEqual([x['id'] for x in result['events']],['lease'])
        self.assertEqual(result['counts'],{'model':1})
        self.assertEqual(result['coverage']['indexed_events'],6)
        self.assertEqual(len(h.query(self.db,end=10,capacity=True)['events']),6)
        self.assertEqual(len(h.query(self.db,end=10,resource='obelisk/gpu-0',capacity=True)['events']),6)

    def test_pagination_same_timestamp_has_no_loss_or_duplicates(self):
        for name in ('a','b','c'):self.put(name)
        first=h.query(self.db,end=2,limit=2)
        second=h.query(self.db,end=2,limit=2,before=first['next'])
        ids=[x['id'] for x in first['events']+second['events']]
        self.assertEqual(ids,['c','b','a'])
        self.assertFalse(second['more'])

    def test_page_without_counts_preserves_cursor_and_skips_full_count(self):
        for name in ('a','b','c'):
            self.put(name)
        statements = []
        self.db.set_trace_callback(statements.append)
        first = h.query(self.db, end=2, limit=2, archive_count=False, match_counts=False)
        second = h.query(self.db, end=2, limit=2, before=first['next'], archive_count=False, match_counts=False)
        self.assertIsNone(first['counts'])
        self.assertEqual([r['id'] for r in first['events']+second['events']], ['c','b','a'])
        self.assertFalse(any('count(' in sql.lower() for sql in statements))

    def test_private_payload_fields_not_persisted(self):
        self.put('safe',service_id='host/image-service',job_id='job1',prompt='SECRET',token='SECRET',body='SECRET')
        result=h.query(self.db,end=2)
        self.assertNotIn('SECRET',json.dumps(result))
        self.assertEqual(result['events'][0]['metadata']['job_id'],'job1')

    def test_exact_service_filter(self):
        self.put('model',service_id='host/model-service')
        self.put('unity',service_id='host/unity-service')
        self.assertEqual([r['id'] for r in h.query(self.db,end=2,service='host/unity-service')['events']],['unity'])

    def test_resource_filter_is_exact_and_applies_to_counts_and_pages(self):
        self.put('slice', resource_id='slice/gpu-0')
        self.put('obelisk-a', at=2, resource_id='obelisk/gpu-0')
        self.put('obelisk-b', at=3, resource_id='obelisk/gpu-0')
        self.put('prefix', resource_id='obelisk/gpu-01')
        self.put('unjoined', service_id='obelisk/model-service')
        first=h.query(self.db,end=4,resource='obelisk/gpu-0',limit=1)
        second=h.query(self.db,end=4,resource='obelisk/gpu-0',limit=1,before=first['next'])
        self.assertEqual([e['id'] for e in first['events']+second['events']],['obelisk-b','obelisk-a'])
        self.assertEqual(first['counts'],{'model':2})
        self.assertFalse(second['more'])
        self.assertEqual(first['resources'],['obelisk/gpu-0','obelisk/gpu-01','slice/gpu-0'])
        self.assertEqual(len(h.query(self.db,end=4)['events']),5)
        self.assertEqual(h.query(self.db,end=4,resource="' OR 1=1 --")['events'],[])

    def test_heartbeats_hidden_consistently_but_retained(self):
        for host in ('slice','obelisk'):
            self.put(host,kind='health.reported',service_id=host+'/model-service')
        self.put('work',resource_id='obelisk/gpu-0')
        self.assertEqual([e['id'] for e in h.query(self.db,end=2)['events']],['work'])
        included=h.query(self.db,end=2,heartbeats=True)
        self.assertEqual(len(included['events']),3)
        self.assertEqual(included['coverage']['indexed_events'],3)
        self.assertEqual([e['id'] for e in h.query(self.db,end=2,resource='obelisk/gpu-0',heartbeats=True)['events']],['work'])

    def test_queue_resource_uses_explicit_source_field(self):
        row=h.archived({'kind':'queue_event','source':'source','event':{
            'seq':1,'kind':'execution','at':1,'resource':'slice/gpu-0','state':'complete'}})
        h.put(self.db,row)
        self.assertEqual(h.query(self.db,end=2,resource='slice/gpu-0')['events'][0]['metadata']['resource_id'],'slice/gpu-0')

    def test_legacy_registry_lease_stays_unattributed(self):
        row=h.archived({'kind':'plane_event','cursor':1,'event_type':'lease.granted','observed_at':1})
        h.put(self.db,row)
        result=h.query(self.db,end=2)['events'][0]
        self.assertIsNone(result['service_id'])
        self.assertIn('Unattributed',result['title'])
        self.assertNotIn('lease_id',result['metadata'])

    def test_new_registry_event_preserves_safe_join_ids(self):
        row=h.archived({'kind':'plane_event','cursor':2,'event_type':'lease.queued','observed_at':1,
            'metadata':{'lease_id':'lease1','service_id':'host/unity-service','prompt':'SECRET'}})
        h.put(self.db,row)
        result=h.query(self.db,end=2)['events'][0]
        self.assertEqual(result['lane'],'model')
        self.assertEqual(result['metadata']['lease_id'],'lease1')
        self.assertNotIn('SECRET',json.dumps(result))

    def test_backfill_resume_and_incomplete_tail(self):
        with tempfile.TemporaryDirectory() as folder:
            p=Path(folder)/'events.jsonl'
            first={'kind':'plane_event','cursor':1,'event_type':'doc.commented','observed_at':1}
            second={**first,'cursor':2,'observed_at':2}
            p.write_text(json.dumps(first)+'\n'+json.dumps(second))
            h.import_archives(self.db,[p]);h.import_archives(self.db,[p])
            self.assertEqual(h.query(self.db,end=3)['coverage']['indexed_events'],1)
            with p.open('a') as f:f.write('\n')
            h.import_archives(self.db,[p])
            self.assertEqual(h.query(self.db,end=3)['coverage']['indexed_events'],2)

    def test_query_bounds(self):
        for kwargs in ({'start':float('nan')},{'start':3,'end':2},{'limit':2001},
                       {'before':[float('nan'),'id']}):
            with self.assertRaises(ValueError):h.query(self.db,**kwargs)


if __name__=='__main__':unittest.main()
