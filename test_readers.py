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

def summary(turn,calls,delivered,turn_state='active',status='complete',latest='x',**extra):
    row={'seq':turn,'seat':'seat-'+str(turn),'model':'demo:lane-a','grant':'grant'+str(turn),'turn_state':turn_state,
        'worker':'w','calls':calls,'delivered':delivered,'complete':delivered,'failed':0,'queued':0,'running':0,
        'shown':1,'first_accepted':'2026-01-02T01:00:00.000+00:00','last_accepted':'2026-01-02T03:29:00.000+00:00',
        'generation':2,'generations':2,'revisions':2,'restored':0,
        'latest':{'id':latest,'status':status,'attempt':calls,'delivered':0,'lease':'lease_'+str(turn)},'intent':'PRIVATE'}
    row.update(extra);return row

def bounded(calls,turns,**view):
    """A bounded view as a service's reader prints it: invented ids throughout."""
    return document(calls=calls,turns=turns,view={'mode':'bounded','version':2,'reader':'r','tail':40,
        'complete':True,'fits':True,'rows':len(calls),'folded':0,
        'omitted':{'calls':0,'turns':0,'images':0,'by_class':{}},**view})

class BoundedViewTests(unittest.TestCase):
    def setUp(self):
        self.setting=reader.settings(SETTING)

    def long_turn(self,n=6000):
        """One open turn of n delivered calls, a call with no receipt, and three waiters."""
        calls=[call(f'a{i}',1,'complete','active',i) for i in range(n-35,n+1)]
        calls.append(call('lost',1,'complete','active',n+1,delivered=0))
        calls+=[call(f'w{t}',t,'queued','waiting') for t in (2,3,4)]
        turns=[summary(1,n+1,n,latest='lost'),*[summary(t,1,0,'waiting','queued',latest=f'w{t}',
            first_accepted='2026-01-02T03:13:05.000+00:00',last_accepted='2026-01-02T03:13:05.000+00:00',
            generation=None,generations=0) for t in (2,3,4)]]
        return bounded(calls,turns,folded=n-36)

    def test_a_long_open_turn_three_waiters_and_a_lost_receipt_fit_and_count_exactly(self):
        value=self.long_turn()
        self.assertLess(len(json.dumps(value)),reader.MAX_BYTES//100)
        result=reader.project(reader.parse(json.dumps(value)),self.setting)
        rows=result['executions']
        self.assertEqual({k:v['state'] for k,v in rows.items()},
            {'turn-1':'held','turn-2':'queued','turn-3':'queued','turn-4':'queued'})
        one=rows['turn-1']
        # Exact from the summary: no "at least", and delivered is of the whole turn.
        self.assertEqual((one['calls'],one['calls_seen'],one['delivered'],one['rows'],one['calls_exact']),(6001,6001,6000,37,True))
        self.assertEqual(one['first_accepted'],reader._time('2026-01-02T01:00:00+00:00'))
        self.assertEqual((one['generations'],one['call_state'],one['turn_state']),(2,'complete','active'))
        self.assertNotIn('state_reason',one)
        self.assertEqual(result['coverage'],{'mode':'bounded','complete':True,'folded':5964,
            'omitted_calls':0,'omitted_turns':0,'omitted_images':0})
        self.assertNotIn('PRIVATE',json.dumps(result))

    def test_the_same_turn_as_a_plain_tail_is_refused_which_is_the_failure_this_prevents(self):
        rows=[call(f'a{i}',1,'complete','active',i) for i in range(1,6002)]
        with self.assertRaises(reader.ReadError):
            reader.project(document(calls=rows),self.setting)

    def test_a_plain_tail_document_projects_as_before(self):
        result=reader.project(document(),self.setting)
        self.assertNotIn('coverage',result)
        self.assertNotIn('calls_exact',result['executions']['turn-1'])
        self.assertEqual((result['executions']['turn-4']['calls'],result['executions']['turn-4']['calls_seen']),(7,1))
        # The one addition: a turn in a state this viewer doesn't know says that is why.
        self.assertEqual({k:v.get('state_reason') for k,v in result['executions'].items() if v['state']=='uncertain'},
            {'turn-9':'unrecognised','turn-10':'unrecognised'})

    def test_calls_turn_summaries_and_image_jobs_left_out_are_three_counts_never_one(self):
        # 2,504 one-call waiting turns, 2,000 shown: 504 calls and the same 504 turns' summaries.
        calls=[call(f'w{t}',t,'queued','waiting') for t in range(1,2001)]
        turns=[summary(t,1,0,'waiting','queued',latest=f'w{t}') for t in range(1,2001)]
        value=bounded(calls,turns,complete=False,omitted={'calls':504,'turns':504,'images':2,'by_class':{'waiting':504,'open_images':2}})
        cover=reader.project(value,self.setting)['coverage']
        self.assertEqual((cover['complete'],cover['omitted_calls'],cover['omitted_turns'],cover['omitted_images']),(False,504,504,2))
        self.assertNotIn(1008,cover.values());self.assertNotIn(1010,cover.values())
        self.assertNotIn('omitted',cover)   # there is no single "missing" number

    def test_a_turn_summarised_with_no_rows_is_unknown_and_stays_listed(self):
        value=self.long_turn()
        value['calls']=[c for c in value['calls'] if c['id']!='w4']
        value['view'].update(complete=False,omitted={'calls':1,'turns':0,'images':0,'by_class':{'waiting':1}})
        result=reader.project(value,self.setting)
        four=result['executions']['turn-4']
        self.assertEqual((four['state'],four['state_reason'],four['owner'],four['calls'],four['rows'],four['turn_state']),
            ('uncertain','partial_view','seat-4',1,0,'waiting'))

    def test_a_turn_whose_latest_call_is_not_shown_makes_no_held_claim(self):
        # One slot, two mandatory rows of one open turn: the earlier call, complete with
        # no receipt, is shown; the later running call is only named by the summary.
        early=call('early',1,'complete','active',5,delivered=0,accepted='2026-01-02T02:00:00.000+00:00')
        value=bounded([early],[summary(1,6,4,status='running',latest='later',last_accepted='2026-01-02T03:20:00.000+00:00')],
            complete=False,omitted={'calls':1,'turns':0,'images':0,'by_class':{'started':1}})
        row=reader.project(value,self.setting)['executions']['turn-1']
        # Without the guard this read "held" since 02:00: a silent holder that is in fact running.
        self.assertEqual((row['state'],row['state_reason'],row['call_state']),('uncertain','partial_view','running'))
        self.assertEqual(row['latest_accepted'],reader._time('2026-01-02T03:20:00+00:00'))
        self.assertEqual((row['calls'],row['rows']),(6,1))
        # Shown, the same later call gives the turn its real state.
        later=call('later',1,'running','active',6,accepted='2026-01-02T03:20:00.000+00:00')
        whole=bounded([early,later],[summary(1,6,4,status='running',latest='later')])
        self.assertEqual(reader.project(whole,self.setting)['executions']['turn-1']['state'],'running')
        # A view that calls itself complete while hiding a turn's latest call is refused.
        with self.assertRaises(reader.ReadError):
            reader.project(bounded([early],[summary(1,6,4,status='running',latest='later')]),self.setting)
        # A finished turn is not an open question: its old undelivered row may stand alone.
        done=call('old',1,'failed','done',2,delivered=0)
        closed=bounded([done],[summary(1,9,8,'done','complete',latest='last')])
        self.assertEqual(reader.project(closed,self.setting)['executions']['turn-1']['state'],'failed')

    def test_a_call_the_service_calls_uncertain_is_not_the_same_as_an_unrecognised_one(self):
        calls=[call('u1',1,'uncertain','active',3,delivered=0),call('p1',2,'paused','active',1),
               call('e1',3,'uncertain','active',1,delivered=0),call('e2',3,'queued','active'),
               call('d1',4,'uncertain','done',1,delivered=0)]
        turns=[summary(1,3,2,status='uncertain',latest='u1'),summary(2,1,1,status='paused',latest='p1'),
               summary(3,2,0,status='queued',latest='e2'),summary(4,1,0,'done','uncertain',latest='d1')]
        rows=reader.project(bounded(calls,turns),self.setting)['executions']
        self.assertEqual({k:(v['state'],v.get('state_reason')) for k,v in rows.items()},
            {'turn-1':('uncertain','service_uncertain'),'turn-2':('uncertain','unrecognised'),
             'turn-3':('uncertain','service_uncertain'),   # an earlier call of the open turn is uncertain
             'turn-4':('uncertain','service_uncertain')})  # its only call never resolved
        self.assertEqual((rows['turn-1']['call_state'],rows['turn-2']['call_state']),('uncertain',None))

    def test_the_services_own_uncertain_turn_keeps_its_word(self):
        # The service marks turn and call uncertain together. A turn marked
        # uncertain whose latest call reads complete is still the service's finding.
        calls=[call('a1',1,'uncertain','uncertain',2,delivered=0),call('b1',2,'complete','uncertain',1)]
        turns=[summary(1,2,1,'uncertain','uncertain',latest='a1'),summary(2,1,1,'uncertain','complete',latest='b1')]
        rows=reader.project(bounded(calls,turns),self.setting)['executions']
        self.assertEqual({k:(v['state'],v['state_reason'],v['turn_state']) for k,v in rows.items()},
            {'turn-1':('uncertain','service_uncertain','uncertain'),
             'turn-2':('uncertain','service_uncertain','uncertain')})
        plain=reader.project({k:v for k,v in bounded(calls,turns).items() if k not in('view','turns')},self.setting)['executions']
        self.assertEqual({k:(v['state'],v['state_reason'],v['turn_state']) for k,v in plain.items()},
            {'turn-1':('uncertain','service_uncertain','uncertain'),
             'turn-2':('uncertain','service_uncertain','uncertain')})

    def test_a_view_that_does_not_fit_is_refused_not_read_as_an_empty_queue(self):
        value=bounded([],[],complete=False,fits=False,omitted={'calls':4,'turns':4,'images':0,'by_class':{}})
        with self.assertRaises(reader.ReadError) as caught:
            reader.project(value,self.setting)
        self.assertEqual(str(caught.exception),'reader view does not fit its limit')

    def test_a_malformed_bounded_view_is_refused(self):
        good=self.long_turn()
        def change(**kw):
            value=json.loads(json.dumps(good));value.update(kw);return value
        def view(**kw):
            value=json.loads(json.dumps(good));value['view'].update(kw);return value
        for label,value in {'no summaries':{k:v for k,v in good.items() if k!='turns'},
                'summaries not a list':change(turns={}),'summary not an object':change(turns=['x']),
                'coverage not stated':view(complete='yes'),'fit not stated':view(fits=None),
                'no omitted counts':view(omitted=None),'one total instead of units':view(omitted={'waiting':3}),
                'complete with rows left out':view(omitted={'calls':1,'turns':0,'images':0}),
                'incomplete with nothing left out':view(complete=False),
                'summary without counts':change(turns=[summary(1,None,0)]),
                'more delivered than calls':change(turns=[summary(1,5,6)]),
                'fewer calls than rows':change(turns=[summary(1,3,3,latest='lost')]+good['turns'][1:]),
                'another seat':change(turns=[summary(1,6001,6000,latest='lost',seat='other')]+good['turns'][1:]),
                'turn twice':change(turns=good['turns']+[summary(1,6001,6000,latest='lost')]),
                'complete but a turn has no rows':change(turns=good['turns']+[summary(9,4,4)]),
                'too many summaries':change(turns=[summary(n,1,1) for n in range(reader.MAX_CALLS+1)])}.items():
            with self.subTest(label), self.assertRaises(reader.ReadError):
                reader.project(value,self.setting)

if __name__=='__main__':unittest.main()
