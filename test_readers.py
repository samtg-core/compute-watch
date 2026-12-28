import importlib.util
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

class QueueReaderTests(unittest.TestCase):
    def test_baseline_carries_explicit_resource_without_request_content(self):
        path=Path(__file__).parent/'readers/queue-event-stream.py'
        spec=importlib.util.spec_from_file_location('queue_reader_test',path)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as folder:
            journal=Path(folder)/'queue.sqlite'
            with sqlite3.connect(journal) as db:
                db.executescript("CREATE TABLE metadata_events(seq INTEGER); CREATE TABLE grants(id TEXT, owner TEXT, resource TEXT, model TEXT); CREATE TABLE executions(id TEXT,state TEXT,grant_id TEXT,request TEXT);")
                db.execute("INSERT INTO grants VALUES(?,?,?,?)",('g','caller','new-host/pool','model:lane-b'))
                db.execute("INSERT INTO executions VALUES(?,?,?,?)",('e','queued','g','PRIVATE'))
            baseline=module.read_baseline(journal)
            self.assertEqual(baseline['requests'][0]['resource'],'new-host/pool')
            self.assertEqual(baseline['requests'][0]['model'], 'model:lane-b')
            self.assertNotIn('PRIVATE',str(baseline))
            self.assertNotIn('created',baseline['requests'][0])   # an older journal without times still reads
            with sqlite3.connect(journal) as db:
                db.executescript('ALTER TABLE executions ADD COLUMN created REAL; ALTER TABLE executions ADD COLUMN updated REAL; UPDATE executions SET created=10,updated=20;')
            row=module.read_baseline(journal)['requests'][0]
            self.assertEqual((row['created'],row['updated']),(10,20))


import model_service_reader as reader

SETTING={'kind':'model-service-reader','name':'host-a-service','route':'compute-host',
    'service_id':'host-a/model-service-next','resource_ids':['host-a/gpu-0'],
    'reader':'var/service/tools/service-read.py','tail':40}

def call(ident,turn,status,turn_state,attempt=None,**extra):
    row={'id':ident,'seq':turn,'attempt':attempt,'status':status,'turn_state':turn_state,
        'delivered':int(status=='complete'),'seat':'seat-'+str(turn),'model':'demo:lane-a',
        'purpose':'foreground','accepted':f'2026-01-02T03:{4+(attempt or 9):02d}:05.000+00:00',
        'lease':'lease_'+str(turn),'grant':'grant'+str(turn),'worker':'w','previous':None,
        'prompt':'PRIVATE','intent':'PRIVATE'}
    row.update(extra);return row

def document(**extra):
    """Synthetic reader output: every id, seat and lease here is invented."""
    value={'as_of':'2026-01-02T03:30:00+00:00','service':'host-a/model-service-next',
        'resource':'host-a/gpu-0','revision':'r','listener':1,'accepting':True,
        'totals':{'accepted':9,'complete':7,'delivered':6,'terminal_turns':2},
        'claims':[{'worker':'w','lease_id':'lease_1','state':'handed_off'}],
        'unadmitted':[],'recent_refusals':[{'seat':'PRIVATE','reason':'PRIVATE'}],
        'settlements':{'PRIVATE':{}},'faults':[['PRIVATE']],'calls':[
            call('a1',1,'complete','active',1),call('a3',1,'running','active',3),
            call('a2',1,'complete','active',2),                      # out of order on purpose
            call('b1',2,'queued','waiting'),                         # waiting for capacity
            call('c1',3,'complete','held',1),call('c2',3,'complete','held',2),
            call('d7',4,'running','active',7,purpose='compaction'),  # tail cut the first six
            call('e1',5,'complete','done',1),call('f1',6,'cancelled','cancelled',1),
            call('g1',7,'failed','done',1),call('h1',8,'complete','active',1),
            call('i1',9,'paused','active',1),call('j1',10,'complete','parked',1)]}
    value.update(extra);return value

class ModelServiceReaderTests(unittest.TestCase):
    def setUp(self):
        self.setting=reader.settings(SETTING)

    def test_turns_are_folded_from_calls_with_only_allowlisted_fields(self):
        result=reader.project(document(),self.setting)
        rows=result['executions']
        self.assertEqual({k:v['state'] for k,v in rows.items()},{'turn-1':'running','turn-2':'queued',
            'turn-3':'held','turn-4':'running','turn-5':'complete','turn-6':'cancelled',
            'turn-7':'failed','turn-8':'held','turn-9':'uncertain','turn-10':'uncertain'})
        first=rows['turn-1']
        self.assertEqual((first['owner'],first['model'],first['resource_id'],first['lease_id'],first['grant_id']),
            ('seat-1','demo:lane-a','host-a/gpu-0','lease_1','grant1'))
        self.assertEqual((first['calls'],first['calls_seen'],first['delivered'],first['purpose'],first['call_state']),
            (3,3,2,'foreground','running'))
        self.assertEqual(first['first_accepted'],reader._time('2026-01-02T03:05:05+00:00'))
        self.assertEqual(first['latest_accepted'],reader._time('2026-01-02T03:07:05+00:00'))
        self.assertEqual((rows['turn-2']['calls'],rows['turn-2']['delivered'],rows['turn-2']['turn_state']),(1,0,'waiting'))
        self.assertEqual((rows['turn-3']['calls'],rows['turn-3']['delivered'],rows['turn-3']['turn_state']),(2,2,'held'))
        self.assertEqual((rows['turn-4']['calls'],rows['turn-4']['calls_seen'],rows['turn-4']['purpose']),(7,1,'compaction'))
        self.assertEqual(result['observed_at'],reader._time('2026-01-02T03:30:00+00:00'))
        self.assertEqual((result['queue_kind'],result['service_id'],result['accepting']),('model','host-a/model-service-next',True))
        self.assertEqual(result['claims'],[{'lease_id':'lease_1','state':'handed_off'}])
        self.assertNotIn('PRIVATE',json.dumps(result))

    def test_a_dispatched_turn_with_a_new_waiting_call_counts_both(self):
        rows=reader.project(document(calls=[call('a1',1,'complete','active',1),call('a2',1,'queued','active')]),self.setting)['executions']
        self.assertEqual((rows['turn-1']['state'],rows['turn-1']['calls'],rows['turn-1']['delivered']),('queued',2,1))

    def test_unknown_and_wrongly_typed_optional_fields_are_dropped_not_fatal(self):
        rows=reader.project(document(calls=[call('a1',1,'running','active',1,model=7,lease=['x'],
            purpose={'a':1},accepted='yesterday',delivered='yes',grant=None,novel_field={'deep':'PRIVATE'})],
            totals='n/a',claims={'x':1},accepting='yes',new_top_level=1),self.setting)
        row=rows['executions']['turn-1']
        self.assertEqual((row['state'],row['model'],row['lease_id'],row['purpose'],row['latest_accepted'],row['delivered']),
            ('running',None,None,None,None,0))
        self.assertEqual((rows['accepting'],rows['claims'],rows['totals']['accepted']),(None,[],None))

    def test_malformed_or_partial_documents_are_refused(self):
        good=document()
        for label,value in {'no as_of':{k:v for k,v in good.items() if k!='as_of'},
                'bad as_of':document(as_of='soon'),'no calls':{k:v for k,v in good.items() if k!='calls'},
                'calls not list':document(calls={}),'call not object':document(calls=['x']),
                'call without id':document(calls=[{k:v for k,v in call('a',1,'running','active').items() if k!='id'}]),
                'call without turn':document(calls=[call('a',None,'running','active')]),
                'call without state':document(calls=[call('a',1,None,'active')]),
                'two seats in one turn':document(calls=[call('a',1,'complete','active',1),call('b',1,'running','active',2,seat='other')]),
                'another service':document(service='host-b/model-service-next'),
                'another resource':document(resource='host-b/gpu-0'),
                'too many calls':document(calls=[call('a',1,'complete','done',1)]*(reader.MAX_CALLS+1)),
                'not an object':[good]}.items():
            with self.subTest(label), self.assertRaises(reader.ReadError):
                reader.project(value,self.setting)
        for label,text in {'empty':'','banner only':'Connecting to host...\n','truncated':json.dumps(good)[:200],
                'list':'[]','too large':' '*(reader.MAX_BYTES+1),'traceback':'Traceback (most recent call last):'}.items():
            with self.subTest(label), self.assertRaises(reader.ReadError):
                reader.parse(text)
        self.assertEqual(reader.parse('Connecting to host...\n'+json.dumps(good)+'\n'),good)
        self.assertEqual(reader.parse(json.dumps(good).encode()),good)

    def test_settings_come_from_configuration_and_are_bounded(self):
        setting=self.setting
        self.assertEqual((setting['interval'],setting['timeout'],setting['python'],len(setting['source_id'])),(30,12,'python3',12))
        self.assertEqual(reader.command(setting),['python3','-IBS','var/service/tools/service-read.py','--tail','40'])
        self.assertEqual(reader.command(reader.settings({**SETTING,'python':'/opt/python','tail':5,'reader':'/abs/read.py'})),
            ['/opt/python','-IBS','/abs/read.py','--tail','5'])
        self.assertEqual(reader.settings({**SETTING,'interval':10})['timeout'],10)
        self.assertEqual(reader.settings({**SETTING,'source_id':'chosen-id'})['source_id'],'chosen-id')
        # A new reader path for the same service keeps its identity; another service does not share it.
        self.assertEqual(reader.settings({**SETTING,'reader':'var/other.py'})['source_id'],setting['source_id'])
        self.assertNotEqual(reader.settings({**SETTING,'service_id':'host-a/other'})['source_id'],setting['source_id'])
        for label,change in {'no reader':{'reader':None},'option as reader':{'reader':'--help'},'no tail':{'tail':None},
                'tail text':{'tail':'40'},'tail zero':{'tail':0},'tail huge':{'tail':10**6},'two resources':{'resource_ids':['a','b']},
                'no resource':{'resource_ids':[]},'no service':{'service_id':''},'no route':{'route':None},
                'fast interval':{'interval':1},'slow interval':{'interval':600},'timeout over interval':{'interval':10,'timeout':11},
                'timeout zero':{'timeout':0},'interval text':{'interval':'30'},'python option':{'python':'-c'}}.items():
            with self.subTest(label), self.assertRaises(reader.ReadError):
                reader.settings({**SETTING,**change})

if __name__=='__main__':unittest.main()
