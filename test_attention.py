import importlib.util
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location('attention',Path(__file__).with_name('attention.py'))
a=importlib.util.module_from_spec(spec);spec.loader.exec_module(a)

NOW=1_000_000.0
def turn(state,owner,first,latest,**more):
    return {'state':state,'owner':owner,'model':'m','resource_id':'host/gpu','purpose':'foreground',
            'first_accepted':NOW-first,'latest_accepted':NOW-latest,**more}
def world(executions,fresh=True,**agents):
    sources={'queue:host':{'ok':True,'checked':NOW-(5 if fresh else 500),'queue_kind':'model','source_id':'q1'},
             'queue:images':{'ok':True,'checked':NOW,'queue_kind':'image','source_id':'q2'},
             'rail:creative':{'ok':True,'checked':NOW-5}}
    reader='model-service-reader' if any('latest_accepted' in r for r in executions.values()) else None
    current={'queues':{'q1':{'service_id':'host/model-service','reader':reader,'executions':executions}},**agents}
    return current,sources


class AttentionTests(unittest.TestCase):
    def one(self,executions,**kw):
        current,sources=world(executions,**kw)
        return a.waiting_behind(current,sources,NOW)

    def test_an_active_holder_with_others_waiting_is_the_queue_working(self):
        found=self.one({'turn-1':turn('running','deepseek',6600,60,turn=1,calls=32),
                        'turn-2':turn('queued','producer',6500,6500),'turn-3':turn('queued','producer',2200,2200),
                        'turn-4':turn('queued','creative',300,300)})  # under ten minutes: not yet worth showing
        self.assertEqual(len(found),1)
        row=found[0]
        self.assertEqual((row['level'],row['waiting'],row['longest_wait_s']),('info',2,6500))
        self.assertEqual(row['waiting_owners'],{'producer':2})
        self.assertEqual((row['holders'][0]['owner'],row['holders'][0]['last_call_s'],row['holders'][0]['open_s']),('deepseek',60,6600))

    def test_only_a_holder_with_no_call_for_ten_minutes_or_no_holder_is_marked(self):
        waiting={'turn-2':turn('queued','producer',1200,1200)}
        long_call=self.one({'turn-1':turn('running','deepseek',6600,900),**waiting})[0]
        self.assertEqual(long_call['level'],'info')        # one long call is being served, not silent
        tool=self.one({'turn-1':turn('held','deepseek',6600,30),**waiting})[0]
        self.assertEqual((tool['level'],tool['holders'][0]['state']),('info','held'))   # between calls, running a tool
        idle=self.one({'turn-1':turn('held','deepseek',6600,900),**waiting})[0]
        self.assertEqual(idle['level'],'attention')
        unsure=self.one({'turn-1':turn('uncertain','deepseek',6600,900),**waiting})[0]
        self.assertEqual(unsure['level'],'attention')
        mixed=self.one({'turn-1':turn('held','deepseek',6600,900),'turn-0':turn('running','creative',99,50),**waiting})[0]
        self.assertEqual(mixed['level'],'info')            # one holder still working is enough
        nobody=self.one(waiting)[0]
        self.assertEqual((nobody['level'],nobody['held_by'],nobody['holders']),('attention','nothing this viewer can see',[]))
        tail=self.one({'turn-1':turn('running','deepseek',600,60,calls=400,calls_seen=20),**waiting})[0]
        self.assertTrue(tail['holders'][0]['open_at_least'])
        self.assertFalse(long_call['holders'][0]['open_at_least'])

    def test_nothing_is_claimed_from_a_stale_source_or_a_row_without_times(self):
        waiting={'turn-1':turn('running','deepseek',6600,900),'turn-2':turn('queued','producer',1200,1200)}
        self.assertEqual(self.one(waiting,fresh=False),[])
        current,sources=world(waiting,fresh=False)
        view=a.derive(current,sources,NOW)
        self.assertEqual(view['judged']['queues_unknown'],['queue:host'])   # said, not shown as clean
        self.assertNotIn('queue:images',view['judged']['queues']+view['judged']['queues_unknown'])
        self.assertEqual(view['judged']['queues_incomplete'],{})
        left={'calls':504,'turns':504,'images':0}
        current,sources=world(waiting);sources['queue:host']['incomplete']=left
        self.assertEqual(a.derive(current,sources,NOW)['judged']['queues_incomplete'],{'queue:host':left})   # a reader that left rows out is said
        sources['queue:host']['checked']=NOW-500
        self.assertEqual(a.derive(current,sources,NOW)['judged']['queues_incomplete'],{})   # stale: already under unknown
        journal={'call-1':{'state':'queued','owner':'producer','resource_id':'host/gpu'}}  # no time at all
        self.assertEqual(self.one(journal),[])
        current,sources=world(journal)
        self.assertEqual(a.derive(current,sources,NOW)['judged']['queued_without_time'],{'host/model-service':1})

    def test_a_reader_turn_is_an_uncertain_call_only_when_the_service_says_so(self):
        rows={'turn-1':turn('uncertain','deepseek',6600,900,state_reason='service_uncertain'),
              'turn-2':turn('uncertain','creative',6600,900,state_reason='unrecognised'),
              'turn-3':turn('uncertain','producer',6600,900,state_reason='partial_view'),
              'turn-4':turn('uncertain','older',6600,900)}
        current,sources=world(rows)
        found=a.uncertain_calls(current,sources,NOW)
        self.assertEqual([(f['call'],f['owner'],f['uncertain_s']) for f in found],[('turn-1','deepseek',900)])

    def journal(self,state,owner,age):
        return {'state':state,'owner':owner,'model':'whisper','resource_id':'host/gpu','grant_id':'g','state_at':NOW-age}

    def test_an_uncertain_journal_call_shows_at_once_with_what_is_queued_behind_it(self):
        # 27 Dec: a failed transcription went uncertain and the gateway started nothing for hours.
        calls={'d8dd':self.journal('uncertain','producer',5),'1ef9':self.journal('queued','producer',2)}
        current,sources=world(calls)
        first=a.derive(current,sources,NOW)['states']
        self.assertEqual([x['kind'] for x in first],['call_uncertain'])       # before anyone has waited ten minutes
        self.assertEqual((first[0]['level'],first[0]['owner'],first[0]['queued_behind'],first[0]['uncertain_s']),('attention','producer',1,5))
        later={'d8dd':self.journal('uncertain','producer',21600),'1ef9':self.journal('queued','producer',21590),
               'b525':self.journal('queued','admin',900)}
        current,sources=world(later)
        kinds={x['kind']:x for x in a.derive(current,sources,NOW)['states']}
        self.assertEqual(kinds['call_uncertain']['queued_owners'],{'admin':1,'producer':1})
        wait=kinds['waiting_behind_turn']
        self.assertEqual((wait['level'],wait['waiting'],wait['longest_wait_s'],wait['holders'][0]['last_call_s']),('attention',2,21590,21600))

    def test_a_reader_turn_in_an_unrecognised_state_is_not_called_an_uncertain_call(self):
        turns={'turn-1':turn('uncertain','deepseek',6600,900),'turn-2':turn('queued','producer',1200,1200)}
        current,sources=world(turns)
        self.assertEqual(a.uncertain_calls(current,sources,NOW),[])
        states=a.derive(current,sources,NOW)['states']           # it still counts as a holder, by time
        self.assertEqual([(x['kind'],x['level'],x['holders'][0]['state']) for x in states],[('waiting_behind_turn','attention','uncertain')])

    def test_journal_calls_waiting_with_no_visible_holder_are_shown_but_not_marked(self):
        row=self.one({'1ef9':self.journal('queued','producer',900)})[0]
        self.assertEqual((row['level'],row['waiting']),('info',1))   # a journal can't show a turn between calls
        self.assertIn('not held turns',row['held_by'])

    def test_rail_states_errors_in_a_row_and_a_quiet_open_turn(self):
        agents={'creative@2615':{'seat':'creative','thread':'thread-2615','source':'rail:creative',
                                  'turn_state':'turn open (inference state separate)','progress':NOW-2400,'tools':3,
                                  'errors_in_a_row':0},
                'creative@2618':{'seat':'creative','thread':'thread-2618','source':'rail:creative',
                                  'turn_state':'turn ended (see terminal status)','progress':NOW-60,'errors_in_a_row':5,'last_error_at':NOW-7200},
                'creative@2620':{'seat':'creative','thread':'thread-2620','source':'rail:creative',
                                  'turn_state':'turn ended (see terminal status)','progress':NOW-60,'errors_in_a_row':4,'last_error_at':NOW-7*86400},
                'creative@1793':{'seat':'creative','thread':'thread-1793','source':'rail:creative',
                                  'turn_state':'turn open (inference state separate)','progress':NOW-56*86400,'tools':18},
                'producer@1':{'seat':'producer','thread':'thread-1','source':'rail:producer',
                              'turn_state':'turn open (inference state separate)','progress':NOW-9000}}
        current,sources=world({},**agents)
        found=a.rail_states(current,sources,NOW)
        self.assertEqual([(x['kind'],x['level'],x['thread']) for x in found],
                         [('turn_open_no_event','info','thread-2615'),('turns_ending_in_error','attention','thread-2618')])
        self.assertEqual(found[1]['last_error_s'],7200)  # last week's run on 2620 is not a state
        self.assertEqual(found[0]['quiet_s'],2400)   # producer's rail has no fresh source: not judged


if __name__=='__main__':
    unittest.main()
