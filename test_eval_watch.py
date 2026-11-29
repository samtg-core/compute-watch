import datetime
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from eval_watch import project


class EvalProjection(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = dict(label='baseline', host='test', cases=self.root/'cases',
                           attempt='trial-{case}', controller=r'/runner.py', hold=self.root/'hold',
                           ledger=self.root, sample=self.root/'sample')
        self.config['cases'].write_text('A\nB\n')
        self.config['hold'].touch()
        data = json.dumps(dict(observed_at='2026-01-01',scored_attempts=[
            dict(attempt='trial-a',passed=False,model={'name':'example'})])).encode()
        (self.root/'manifest.json').write_bytes(data)
        (self.root/'manifest.upload.json').write_text(json.dumps(dict(id=1,sha256=hashlib.sha256(data).hexdigest())))
        (self.root/'published-ledger.json').write_text('{"file":1,"path":"manifest.json"}')
        stamp = datetime.datetime.fromtimestamp(1000,datetime.timezone.utc).isoformat()
        sample = dict(ended=stamp, hosts={'test': {'executions': [
            dict(owner='hermes-trial-b',state='queued'),dict(owner='other',state='running')]}})
        self.config['sample'].write_text(json.dumps(sample)+'\n{"partial"')

    def test_parked_and_queued(self):
        row = project(self.config, 1010, ['/opt/python /runner.py'])
        self.assertEqual(row['executions'], [dict(case='B',state='queued')])
        self.assertTrue(row['parked'] and row['controller'])
        self.assertEqual(row['scores'], {'A':False})

    def test_readiness_is_visible_without_counting_as_a_scored_case(self):
        self.config['qualification_attempt'] = 'trial-e0'
        sample = json.loads(self.config['sample'].read_text().splitlines()[0])
        sample['hosts']['test']['executions'] = [
            dict(owner='hermes-trial-e0', state='running'),
            dict(owner='hermes-other-e0', state='running')]
        self.config['sample'].write_text(json.dumps(sample)+'\n')
        row = project(self.config, 1010, [])
        self.assertEqual(row['executions'], [dict(case='E0 readiness',state='running')])
        self.assertEqual((row['total'], row['scores']), (2, {'A':False}))

    def test_sample_appended_after_snapshot_started(self):
        row = project(self.config, 999, [])
        self.assertEqual(row['executions'], [dict(case='B', state='queued')])
        self.assertIsNone(project(self.config, 994, [])['executions'])

    def test_stale_sample_and_corrupt_ledger(self):
        (self.root/'manifest.json').write_text('{}')
        row = project(self.config, 1201, None)
        for key in ('scores','executions','controller'):
            self.assertIsNone(row[key])

    def test_progress_is_fresh_and_matches_exact_execution_state(self):
        sample = json.loads(self.config['sample'].read_text().splitlines()[0])
        sample['hosts']['test']['executions'][0]['id'] = 'original'
        self.config['sample'].write_text(json.dumps(sample)+'\n')
        progress = self.root/'sample.progress.json'
        call = dict(state='queued', completed_calls=23, events=0, elapsed_seconds=45, started_at=965)
        progress.write_text(json.dumps(dict(at=1000, calls={'original':call})))
        detail, = project(self.config, 1010, [])['executions']
        self.assertEqual(detail['completed_calls'], 23)
        self.assertEqual(detail['started_at'], 965)
        self.assertNotIn('completed_calls', project(self.config, 1095, [])['executions'][0])
        call['state']='running'
        progress.write_text(json.dumps(dict(at=1000, calls={'original':call})))
        self.assertNotIn('completed_calls', project(self.config, 1010, [])['executions'][0])
