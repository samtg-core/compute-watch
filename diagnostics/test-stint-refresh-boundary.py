"""Offline characterization: partial multi-model refresh can rotate idle affinity.

Passing reproduces current behaviour, NOT a fix. No provider, registry, remote
process, live journal or worker is used. Set SERVICES_REPO to another snapshot.
"""
import asyncio
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, os.environ.get('SERVICES_REPO', str(ROOT/'samcloud/repos/services-inference-arbitration')))
from ollama.inference_arbiter import Arbiter, Conflict, StintPolicy
from ollama.inference_bootstrap import CapacityEvents
from ollama.inference_capacity_source import ManagerCapacitySource


def scenario(partial_refresh, *, actual_refresh=False, keep_running=False, cold_vision=False):
    with tempfile.TemporaryDirectory() as folder, patch('ollama.inference_arbiter.time.time', return_value=100):
        journal = Arbiter(Path(folder)/'queue.sqlite', stint_policy=StintPolicy(idle_grace_seconds=300))
        try:
            model = SimpleNamespace(name='text',lease_id='exact')
            vision = SimpleNamespace(name='vision',lease_id='vision-exact')
            models = ({'text':model, 'vision':vision}
                      if actual_refresh and not cold_vision else {'text':model})
            registry = {'id':'gpu','allocation_mode':'shared','leases':[],
                        'available_memory_mb':50000}
            def no_former_allocation(*a):
                raise Conflict('no former allocation')
            store = SimpleNamespace(service='offline',register=lambda *a,**kw:None,
                                    snapshot=no_former_allocation)
            sc = SimpleNamespace(get_resource=lambda resource:registry,
                                 list_leases=lambda **kw:[{'id':'exact'},{'id':'vision-exact'}])
            capacity = CapacityEvents({'gpu'})
            runtime = SimpleNamespace(capacity=capacity, manager=SimpleNamespace(models=models,sc=sc,
                                      ollama=SimpleNamespace(memory_estimate_mb=lambda name:1000)),
                                      settings=SimpleNamespace(models={'vision':'gpu', 'text':'gpu'},
                                                               reservation_mb={}))
            source = ManagerCapacitySource(runtime, SimpleNamespace(ready=lambda name:True,
                                            actor=SimpleNamespace(store=store),allocation=lambda name:name),
                                           work_permitted=True)
            source.observed_residency['gpu','text'] = ('text',model,'exact')
            source.observed_residency['gpu','vision'] = (('vision',vision,'vision-exact')
                                        if actual_refresh and not cold_vision else ('vision',None,None))
            for name in ('vision','text'):
                source.publish('gpu','available','known',model=name)
            a = journal.submit('a','conversation-a','gpu','text')
            first = journal.enqueue(a['id'],'a','first',{})
            journal.dispatch_next('gpu',permitted_model=source.permitted_model)
            if not keep_running:
                journal.finish(first['id'],{})
            b = journal.submit('b','conversation-b','gpu','text')
            journal.enqueue(b['id'],'b','waiting',{})
            if not keep_running:
                journal.enqueue(a['id'],'a','quick-next-round',{})
            dispatched = []
            def pump(resource):
                item = journal.dispatch_next(resource,permitted_model=source.permitted_model)
                if item is not None:
                    dispatched.append(item['grant']['owner'])
            capacity._pump = pump
            if actual_refresh:
                # Exercise the actual asynchronous collection/publication path;
                # only its external registry/store boundaries are fake.
                asyncio.run(source.refresh({'memory_available_mb':50000}))
                intermediate = journal.get(a['id'],'a')
            else:
                if partial_refresh:
                    source.invalidate('observing')
                # Same final capacity truth in both cases. In the partial refresh,
                # vision becomes available before text has been re-observed.
                source.publish('gpu','available','known',model='vision')
                intermediate = journal.get(a['id'],'a')
                source.publish('gpu','available','known',model='text')
            return {'dispatched':dispatched,'intermediate_a_state':intermediate['state'],
                    'handoff_reason':intermediate['handoff_reason'],
                    'both_models_available_at_end':all(source.permitted_model('gpu',name)
                                                     for name in ('vision','text'))}
        finally:
            journal.close()


class RefreshBoundary(unittest.TestCase):
    def test_control_keeps_quick_round_within_300_second_affinity(self):
        result = scenario(False)
        self.assertEqual(result['dispatched'],['a'])
        self.assertIsNone(result['handoff_reason'])
        self.assertTrue(result['both_models_available_at_end'])

    def test_partial_refresh_reproduces_rotation_without_real_capacity_loss(self):
        result = scenario(True)
        self.assertEqual(result['intermediate_a_state'],'queued')
        self.assertEqual(result['handoff_reason'],'capacity_changed')
        self.assertEqual(result['dispatched'],['b'])
        self.assertTrue(result['both_models_available_at_end'])

    def test_real_refresh_path_also_rotates_idle_affinity(self):
        result = scenario(True,actual_refresh=True)
        self.assertEqual(result['dispatched'],['b'])
        self.assertEqual(result['handoff_reason'],'capacity_changed')
        self.assertTrue(result['both_models_available_at_end'])

    def test_real_refresh_does_not_preempt_active_execution(self):
        result = scenario(True,actual_refresh=True,keep_running=True)
        self.assertEqual(result['dispatched'],[])
        self.assertEqual(result['intermediate_a_state'],'granted')
        self.assertIsNone(result['handoff_reason'])
        self.assertTrue(result['both_models_available_at_end'])

    def test_real_refresh_with_cold_vision_and_resident_text_rotates(self):
        result = scenario(True,actual_refresh=True,cold_vision=True)
        self.assertEqual(result['dispatched'],['b'])
        self.assertEqual(result['handoff_reason'],'capacity_changed')
        self.assertTrue(result['both_models_available_at_end'])


if __name__ == '__main__':
    unittest.main()
