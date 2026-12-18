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
            put(state='released',observed=800,receipt='a'*64,exact=False)
            self.assertIs(read()['exact'],False)
