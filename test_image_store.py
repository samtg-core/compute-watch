import copy
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import image_store as reader


def store(count=1):
    return {'store_id': 'a'*32, 'jobs': {f'job-{i:04d}': {
        'id': f'job-{i:04d}', 'state': 'queued', 'requester': 'caller',
        'lease_id': None, 'output_file_id': None, 'attempts': 0,
        'created_at': i, 'updated_at': i, 'prompt': 'PRIVATE_PROMPT',
        'meta': {'unknown': 'PRIVATE_META'}} for i in range(1, count+1)},
        'debt': {}, 'admission_intents': {}, 'completions': {}}


def write(path, data):
    path.write_text(json.dumps(data))
    path.chmod(0o600)


def snapshot(data, at=100):
    value = reader.project(data)
    return {'kind': 'image_store_snapshot', 'schema': 1, 'observed_at': at,
            'snapshot_id': reader.revision(value), **value}


class ImageReaderTests(unittest.TestCase):
    def test_allowlist_drops_requests_tokens_images_receipts_and_private_intent_keys(self):
        value = store()
        value.update(token='PRIVATE_TOKEN', image='PRIVATE_IMAGE')
        value['admission_intents']['PRIVATE_KEY'] = [{'job_id': 'job-0001', 'attempts': 1,
            'resolved': False, 'body': 'PRIVATE_REQUEST'}]
        value['completions']['job-0001'] = {'ack': {'body': 'PRIVATE_RECEIPT'}, 'attempts': 1}
        projected = reader.project(value)
        self.assertNotIn('PRIVATE', json.dumps(projected))
        self.assertEqual(projected['unresolved_job_ids'], ['job-0001'])
        self.assertEqual(projected['counts']['pending_delivery'], 0)
        self.assertNotIn('image_service', sys.modules)

    def test_ten_debt_jobs_count_one_lease_and_terminal_history_is_not_debt(self):
        value = store(11)
        members = list(value['jobs'])[:10]
        for jid in members:
            value['jobs'][jid].update(state='publishing', lease_id='lease_shared')
            value['debt'][jid] = 'lease_shared'
        value['jobs']['job-0011'].update(state='complete', lease_id='lease_historical')
        bid = 'batch-'+'b'*32
        value['warm_batches'] = {bid: {'batch_id': bid, 'state': 'uncertain',
            'lease_id': 'lease_shared', 'members': members, 'identity': 'PRIVATE_IDENTITY'}}
        result = reader.project(value)
        self.assertEqual(result['counts']['debt_jobs'], 10)
        self.assertEqual(result['counts']['debt_claim_references'], 1)
        self.assertEqual(result['claim_references'], ['lease_shared'])
        self.assertEqual(result['historical_claim_references'], ['lease_historical'])
        self.assertNotIn('PRIVATE', json.dumps(result))
        value['debt'].clear()
        value['warm_batches'][bid]['state'] = 'settled'
        for jid in members: value['jobs'][jid]['state'] = 'complete'
        result = reader.project(value)
        self.assertEqual(result['claim_references'], [])
        self.assertEqual(result['counts']['historical_claim_references'], 2)

    def test_sampler_timestamp_updates_are_not_new_lifecycle(self):
        value = store()
        first = reader.project(value)
        value['jobs']['job-0001']['updated_at'] = 999
        self.assertEqual(reader.revision(first), reader.revision(reader.project(value)))
        value['jobs']['job-0001']['state'] = 'running'
        self.assertNotEqual(reader.revision(first), reader.revision(reader.project(value)))

    def test_viewer_boundary_recomputes_counts_and_ignores_extra_wire_content(self):
        value = snapshot(store())
        value['counts']['running'] = 999
        value['prompt'] = 'PRIVATE_WIRE'
        value['jobs']['job-0001']['prompt'] = 'PRIVATE_WIRE'
        result = reader.project(value, wire=True)
        self.assertEqual(result['counts']['running'], 0)
        self.assertNotIn('PRIVATE', json.dumps(result))

    def test_read_is_coherent_private_and_leaves_source_untouched(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'jobs.json'
            write(path, store())
            before = path.stat()
            result = reader.read_snapshot(path)
            after = path.stat()
            self.assertEqual((before.st_ino,before.st_size,before.st_mtime_ns),
                             (after.st_ino,after.st_size,after.st_mtime_ns))
            self.assertEqual(list(Path(folder).iterdir()), [path])
            self.assertEqual(result['counts']['queued'], 1)
            self.assertNotIn('PRIVATE', json.dumps(result))
            with self.assertRaises(ValueError): reader.read_snapshot(path, max_bytes=5)
            path.chmod(0o644)
            with self.assertRaises(PermissionError): reader.read_snapshot(path)
            self.assertEqual(path.stat().st_mode & 0o777, 0o644)

    def test_missing_or_malformed_source_cli_reports_unknown_not_zero_or_content(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'jobs.json'
            for bad in (None, '{"PRIVATE_PARSE_ERROR"'):
                if bad is not None:
                    path.write_text(bad); path.chmod(0o600)
                result = subprocess.run([sys.executable, str(Path(reader.__file__)), '--store', str(path), '--once'],
                                         capture_output=True, text=True)
                self.assertEqual(result.returncode, 1)
                row = json.loads(result.stdout)
                self.assertEqual(row['kind'], 'image_store_unavailable')
                self.assertNotIn('counts', row)
                self.assertNotIn('PRIVATE', result.stdout+result.stderr)

    def test_symlink_and_unknown_binding_are_not_an_empty_queue(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'jobs.json'; write(path,store())
            link = Path(folder)/'link'; link.symlink_to(path)
            with self.assertRaises(OSError): reader.read_snapshot(link)
        bad = store(); bad['debt']['job-0001'] = 'lease_foreign'
        with self.assertRaises(ValueError): reader.project(bad)
        with self.assertRaises(ValueError): reader.project({'jobs': {}})

    @unittest.skipUnless(hasattr(select, 'kqueue'), 'real filesystem notification requires macOS/BSD')
    def test_real_directory_watch_observes_atomic_replacement(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'jobs.json'; write(path,store())
            watch = reader.StoreWatch(path)
            try:
                replacement = Path(folder)/'replacement.json'
                value=store(); value['jobs']['job-0001']['state']='complete'
                write(replacement,value); os.replace(replacement,path)
                self.assertTrue(watch.wait(1))
                self.assertEqual(reader.read_snapshot(path)['counts']['complete'],1)
            finally: watch.close()

    def test_unsupported_notifications_refuse_without_a_polling_fallback(self):
        with patch.object(reader,'select',SimpleNamespace()):
            with self.assertRaises(RuntimeError): reader.StoreWatch('/private/jobs.json')


if __name__ == '__main__': unittest.main()
