import hashlib, json, tempfile, unittest
from pathlib import Path
import eval_watch, register_eval_lane

class Controls(unittest.TestCase):
    def test_live_stale_and_finished(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            lane=dict(host='device',label='probe',run_type='provider-control',benchmark_id='test',ledger=d)
            for _ in range(2):
                register_eval_lane.register(root,lane)
            def read():
                row,=eval_watch.snapshot(root,1000)['lanes']
                self.assertNotIn('scores',row)
                self.assertNotIn('secret',row)
                return row
            def put(**kw):
                b=dict(schema='provider-control/1',id='test',host='device',secret='private',observed=999,state='decode',generated=5)
                b.update(kw)
                (root/'control.json').write_text(json.dumps(dict(control=b,sha256=hashlib.sha256(json.dumps(b,sort_keys=True).encode()).hexdigest())))
            self.assertEqual(read()['state'],'unavailable')
            put()
            self.assertEqual(read()['generated'],5)
            put(observed=800)
            self.assertEqual(read()['state'],'stale')
            for bad in (dict(state='released'),dict(generated=-1),dict(host='other'),dict(observed=2000)):
                put(**bad)
                self.assertEqual(read()['state'],'unavailable')
            for mode in ('answer', 'throughput'):
                put(state='failed', measurement=mode, observed=800)
                failed=read()
                self.assertEqual(failed['state'],'failed')
                self.assertFalse({'receipt','throughput_receipt','exact','secret'} & failed.keys())
                put(state='failed', measurement=mode, observed=1100)
                self.assertEqual(read()['state'],'unavailable')
            put(state='released',observed=800,receipt='a'*64,exact=False)
            self.assertIs(read()['exact'],False)

            valid = dict(state='released', observed=800, receipt='b'*64,
                         measurement='throughput', prompt_tokens=4096, generated=256,
                         prefill_tps=20.1, decode_tps=11.0)
            put(**valid)
            seen = read()
            self.assertEqual(seen['throughput_receipt'],'b'*64)
            self.assertNotIn('receipt',seen)
            self.assertNotIn('exact',seen)
            for bad in (dict(exact=False),dict(receipt='no'),dict(measurement='other'),
                        dict(generated=0),dict(prompt_tokens=0.5),dict(decode_tps=None),
                        dict(prefill_tps=-1),dict(prefill_tps=0),dict(observed=1040)):
                put(**{**valid,**bad})
                self.assertEqual(read()['state'],'unavailable')
            put(state='running',measurement='throughput')
            self.assertEqual(read()['state'],'running')
            put(state='running',measurement='throughput',observed=800)
            self.assertEqual(read()['state'],'stale')
            put(state='running')
            self.assertEqual(read()['state'],'unavailable')
