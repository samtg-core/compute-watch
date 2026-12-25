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
    current={'queues':{'q1':{'service_id':'host/model-service','executions':executions}},**agents}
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

    def test_a_silent_or_idle_or_unseen_holder_is_the_one_to_look_at(self):
        waiting={'turn-2':turn('queued','producer',1200,1200)}
        silent=self.one({'turn-1':turn('running','deepseek',6600,900),**waiting})[0]
        self.assertEqual(silent['level'],'attention')
        idle=self.one({'turn-1':turn('held','deepseek',6600,30),**waiting})[0]
        self.assertEqual((idle['level'],idle['holders'][0]['state']),('attention','held'))
        nobody=self.one(waiting)[0]
        self.assertEqual((nobody['level'],nobody['held_by'],nobody['holders']),('attention','nothing this viewer can see',[]))

    def test_nothing_is_claimed_from_a_stale_source_or_a_row_without_times(self):
        waiting={'turn-1':turn('running','deepseek',6600,900),'turn-2':turn('queued','producer',1200,1200)}
        self.assertEqual(self.one(waiting,fresh=False),[])
        current,sources=world(waiting,fresh=False)
        view=a.derive(current,sources,NOW)
        self.assertEqual(view['judged']['queues_unknown'],['queue:host'])   # said, not shown as clean
        self.assertNotIn('queue:images',view['judged']['queues']+view['judged']['queues_unknown'])
        journal={'call-1':{'state':'queued','owner':'producer','resource_id':'host/gpu'}}  # no accepted time
        self.assertEqual(self.one(journal),[])

    def test_rail_states_errors_in_a_row_and_a_quiet_open_turn(self):
        agents={'creative@2615':{'seat':'creative','thread':'thread-2615','source':'rail:creative',
                                  'turn_state':'turn open (inference state separate)','progress':NOW-2400,'tools':3,
                                  'errors_in_a_row':0},
                'creative@2618':{'seat':'creative','thread':'thread-2618','source':'rail:creative',
                                  'turn_state':'turn ended (see terminal status)','progress':NOW-60,'errors_in_a_row':5},
                'producer@1':{'seat':'producer','thread':'thread-1','source':'rail:producer',
                              'turn_state':'turn open (inference state separate)','progress':NOW-9000}}
        current,sources=world({},**agents)
        found=a.rail_states(current,sources,NOW)
        self.assertEqual([(x['kind'],x['level'],x['thread']) for x in found],
                         [('turn_open_no_event','info','thread-2615'),('turns_ending_in_error','attention','thread-2618')])
        self.assertEqual(found[0]['quiet_s'],2400)   # producer's rail has no fresh source: not judged


if __name__=='__main__':
    unittest.main()
