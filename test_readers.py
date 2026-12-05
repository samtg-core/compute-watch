import importlib.util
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

if __name__=='__main__':unittest.main()
