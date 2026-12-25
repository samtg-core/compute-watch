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

    def test_utilisation_reserved_memory_unknown_and_unobserved_time(self):
        H=3600; gpu={'resource_id':'host/gpu','service_id':'host/model-service'}
        for minute in range(0,180):  # the host reports for three hours, then the stream is not read
            self.put(f'tick{minute}','plane',at=minute*60,kind='resource.stats',resource_id='host/gpu')
        self.put('p:1','model',at=0,kind='lease.granted',lease_id='L1',memory_mb=1000,**gpu)
        self.put('p:2','model',at=1*H,kind='lease.released',lease_id='L1',**gpu)
        self.put('p:3','model',at=1*H,kind='lease.queued',lease_id='L2',memory_mb=4000,resource_id='host/gpu',service_id='host/image-service')
        self.put('p:4','model',at=1.5*H,kind='lease.granted',lease_id='L2',memory_mb=4000,resource_id='host/gpu',service_id='host/image-service')
        self.put('p:5','model',at=2*H,kind='lease.renewed',lease_id='L2',resource_id='host/gpu',service_id='host/image-service')
        self.put('p:6','model',at=2*H,kind='lease.granted',lease_id='L3',memory_mb=500,**gpu)
        result=h.utilisation(self.db,start=0,end=4*H,buckets=4,active=['L3'],now=4*H)
        self.assertEqual(result['range']['bucket_seconds'],H)
        self.assertEqual(result['observed'],[True,True,True,False])  # no tick in hour 4: unknown, not idle
        row=result['resources'][0]
        self.assertEqual(row['reserved'],[1000.0,2000.0,500.0,500.0])  # L2 held half of hour 2, to its last event
        self.assertEqual(row['services']['host/image-service'],[0.0,2000.0,0.0,0.0])
        self.assertEqual(row['waiting'],[0,1,0,0])
        # L2 has no end and the registry no longer lists it: held to its last event, unknown after.
        self.assertEqual(row['unknown'],[0.0,0.0,4000.0,4000.0])
        self.assertEqual(row['reporting'],[1.0,1.0,1.0,0.0])
        spans={x['lease_id']:x for x in row['spans']}
        self.assertEqual((spans['L1']['state'],spans['L1']['end']),('released',H))
        self.assertTrue(spans['L3']['open']); self.assertFalse(spans['L2']['open'])
        self.assertEqual(spans['L2']['queued'],H)

    def test_utilisation_rollover_closes_the_lease_it_replaces_and_bounds_a_lost_one(self):
        H=3600; gpu={'resource_id':'host/gpu','service_id':'host/model-service'}
        self.put('p:1','model',at=0,kind='lease.granted',lease_id='A',memory_mb=100,**gpu)
        self.put('p:2','model',at=H,kind='lease.rolled_over',lease_id='B',previous_id='A',memory_mb=300,**gpu)
        self.put('p:3','model',at=2*H,kind='lease.released',lease_id='B',**gpu)
        self.put('p:4','model',at=2*H,kind='lease.granted',lease_id='LOST',memory_mb=50,**gpu)
        result=h.utilisation(self.db,start=0,end=12*H,buckets=12,now=12*H)
        row=result['resources'][0]
        self.assertEqual(row['reserved'][:3],[100.0,300.0,0.0])  # never 400: A ended when B took over
        self.assertEqual(row['unknown'][2:9],[50.0]*6+[0.0])      # six hours of unknown, then nothing claimed
        self.assertEqual(result['observed'],[False]*12)
        with self.assertRaises(ValueError):h.utilisation(self.db,start=5,end=5)
        with self.assertRaises(ValueError):h.utilisation(self.db,start=0,end=41*86400)
        with self.assertRaises(ValueError):h.utilisation(self.db,start=0,end=10,buckets=0)

    def test_archive_import_resumes_after_the_volume_gets_a_new_device_number(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'plane-events.jsonl'
            row={'kind':'plane_event','cursor':1,'observed_at':60.0,'event_type':'resource.stats',
                 'title':'t','detail':'d','metadata':{'resource_id':'host/gpu'}}
            path.write_text(json.dumps(row)+'\n')
            h.import_archives(self.db,[path]);h.fold_tick_archive(self.db,path)
            # A reboot: same file and inode, a different device number.
            self.db.execute('UPDATE imports SET device=device+1');self.db.commit()
            with path.open('a') as f:f.write(json.dumps({**row,'cursor':2,'observed_at':120.0})+'\n')
            h.import_archives(self.db,[path]);h.fold_tick_archive(self.db,path)
            self.assertEqual(self.db.execute("SELECT count(*) FROM history").fetchone()[0],2)
            offsets={r['path']:r['offset'] for r in self.db.execute('SELECT * FROM imports')}
            self.assertEqual(set(offsets.values()),{path.stat().st_size})   # resumed, not restarted or refused
            # A different file under the same name is still refused.
            path.unlink();(Path(tmp)/'other').write_text('x');path.write_text(json.dumps(row)+'\n'+json.dumps(row)+'\n'+json.dumps(row)+'\n')
            if path.stat().st_ino!=self.db.execute('SELECT inode FROM imports WHERE path=?',(str(path),)).fetchone()[0]:
                with self.assertRaises(ValueError):h.import_archives(self.db,[path])

    def test_tick_archive_fold_is_resumable_and_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'plane-events.jsonl'
            rows=[{'kind':'plane_event','cursor':n,'observed_at':n*60.0,'event_type':'resource.stats',
                   'title':'t','detail':'d','metadata':{'resource_id':'host/gpu','event_type':'resource.stats'}} for n in range(5)]
            path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            h.fold_tick_archive(self.db,path);h.fold_tick_archive(self.db,path)
            first=self.db.execute('SELECT count(*) FROM resource_ticks').fetchone()[0]
            with path.open('a') as f:f.write(json.dumps({**rows[0],'cursor':9,'observed_at':600.0})+'\n')
            h.fold_tick_archive(self.db,path)
            self.assertEqual(self.db.execute('SELECT count(*) FROM resource_ticks').fetchone()[0],first+1)

    def lease(self,cursor,kind,at,**meta):
        self.put('plane:registry/'+str(cursor),'model',at=at,kind=kind,**meta)

    def test_a_lease_reads_as_one_row_from_grant_through_renewals_to_release(self):
        self.lease(1,'lease.granted',100,lease_id='L1',service_id='obelisk/model-service',
                   resource_id='obelisk/gpu-0',memory_mb=8000,model='test:lane-b')
        for i in range(3):self.lease(2+i,'lease.renewed',700+600*i,lease_id='L1',resource_id='obelisk/gpu-0')
        self.lease(5,'lease.released',2000,lease_id='L1',resource_id='obelisk/gpu-0')
        events=h.query(self.db,end=3000)['events']
        self.assertEqual([e['id'] for e in events],['lease:L1'])
        row=events[0]
        self.assertIn('test:lane-b',row['detail'])
        self.assertEqual(row['metadata']['model'],'test:lane-b')
        self.assertEqual(row['kind'],'lease')
        self.assertEqual(row['at'],100)
        self.assertEqual(row['title'],'obelisk/model-service · lease granted → released')
        self.assertEqual(row['service_id'],'obelisk/model-service')
        self.assertIn('renewed ×3, last 30m after grant',row['detail'])
        self.assertIn('held 31m',row['detail'])
        self.assertIn('8000 MB',row['detail'])
        self.assertEqual(row['metadata']['state'],'released')
        self.assertEqual(len(h.query(self.db,end=3000,lease_events=True)['events']),6)
        self.assertEqual([e['id'] for e in h.query(self.db,end=3000,service='obelisk/model-service')['events']],['lease:L1'])
        self.assertEqual([e['id'] for e in h.query(self.db,end=3000,resource='obelisk/gpu-0')['events']],['lease:L1'])

    def test_a_lease_with_no_service_is_named_by_its_holder(self):
        self.lease(1,'lease.granted',100,lease_id='L1',holder='wafer-producer')
        self.lease(2,'lease.released',200,lease_id='L1',holder='wafer-producer')
        row=h.query(self.db,end=500)['events'][0]
        self.assertEqual(row['title'],'wafer-producer · lease granted → released')
        self.assertIsNone(row['service_id'])
        self.lease(3,'lease.granted',300,lease_id='L2')
        self.assertEqual(h.query(self.db,end=500)['events'][0]['title'],'Unattributed service · lease granted')

    def test_replayed_events_do_not_double_count(self):
        self.lease(1,'lease.granted',100,lease_id='L1',service_id='svc')
        for _ in range(3):self.lease(2,'lease.renewed',400,lease_id='L1')
        self.assertIn('renewed ×1,',h.query(self.db,end=500)['events'][0]['detail'])

    def test_an_open_lease_claims_no_end(self):
        self.lease(1,'lease.granted',100,lease_id='L1',service_id='svc')
        row=h.query(self.db,end=500)['events'][0]
        self.assertEqual(row['title'],'svc · lease granted')
        self.assertIn('no end observed',row['detail'])
        self.assertEqual(row['metadata']['state'],'granted')

    def test_a_rollover_continues_its_predecessor_row(self):
        self.lease(1,'lease.granted',100,lease_id='L1',service_id='svc',memory_mb=800)
        self.lease(2,'lease.rolled_over',500,lease_id='L2',previous_id='L1',service_id='svc',memory_mb=800)
        self.lease(3,'lease.renewed',800,lease_id='L2')
        self.lease(4,'lease.released',1000,lease_id='L2')
        events=h.query(self.db,end=2000)['events']
        self.assertEqual([e['id'] for e in events],['lease:L1'])
        self.assertIn('rolled over ×1',events[0]['detail'])
        self.assertIn('held 15m',events[0]['detail'])
        self.assertEqual(events[0]['metadata']['lease_id'],'L2')
        self.assertTrue(events[0]['detail'].startswith('L2'))

    def test_a_rollover_with_no_known_predecessor_opens_its_own_row(self):
        self.lease(1,'lease.rolled_over',500,lease_id='L2',service_id='svc')
        row=h.query(self.db,end=2000)['events'][0]
        self.assertEqual((row['id'],row['title']),('lease:L2','svc · lease granted'))
        self.assertIn('continued from an earlier lease',row['detail'])
        self.assertNotIn('rolled over',row['detail'])

    def test_a_waiter_cancelled_before_grant_was_never_held(self):
        self.lease(1,'lease.queued',100,lease_id='L1',service_id='svc')
        self.lease(2,'lease.cancelled',160,lease_id='L1')
        row=h.query(self.db,end=2000)['events'][0]
        self.assertEqual(row['title'],'svc · lease queued → cancelled')
        self.assertNotIn('held',row['detail'])
        self.lease(3,'lease.queued',200,lease_id='L3',service_id='svc')
        self.lease(4,'lease.granted',290,lease_id='L3',service_id='svc')
        row=h.query(self.db,end=2000)['events'][0]
        self.assertEqual((row['id'],row['at']),('lease:L3',290))
        self.assertIn('waited 1m',row['detail'])

    def test_lease_rows_built_from_an_archive_imported_before_they_existed(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'plane-events.jsonl'
            lines=[{'kind':'plane_event','cursor':1,'event_type':'lease.granted','source_at':100,'observed_at':100,
                    'metadata':{'lease_id':'L1','service_id':'svc','resource_id':'r/gpu'}},
                   {'kind':'plane_event','cursor':2,'event_type':'ticket.commented','observed_at':150,'metadata':{}},
                   {'kind':'plane_event','cursor':3,'event_type':'lease.renewed','source_at':700,'observed_at':700,
                    'metadata':{'lease_id':'L1','resource_id':'r/gpu'}}]
            path.write_text(''.join(json.dumps(x)+'\n' for x in lines))
            for x in lines:  # imported once, by the old version
                self.db.execute('INSERT INTO history VALUES(?,?,?,?,?,?,?,?,?,?,?)',(
                    'plane:registry/'+str(x['cursor']),'model',x['observed_at'],'t','d',None,None,None,None,
                    x['event_type'],json.dumps(x['metadata'])))
            h.fold_lease_archive(self.db,path)
            h.fold_lease_archive(self.db,path)
            with path.open('a') as out:
                out.write(json.dumps({'kind':'plane_event','cursor':4,'event_type':'lease.released',
                    'source_at':900,'observed_at':900,'metadata':{'lease_id':'L1'}})+'\n')
            h.fold_lease_archive(self.db,path)
        events=h.query(self.db,end=1000)['events']
        self.assertEqual([e['id'] for e in events],['plane:registry/2','lease:L1'])
        self.assertEqual(events[1]['title'],'svc · lease granted → released')
        self.assertIn('renewed ×1,',events[1]['detail'])

    def test_legacy_lease_event_without_its_id_is_not_hidden(self):
        self.lease(1,'lease.renewed',100,resource_id='r/gpu')
        self.assertEqual([e['id'] for e in h.query(self.db,end=200)['events']],['plane:registry/1'])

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
