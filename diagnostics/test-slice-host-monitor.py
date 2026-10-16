#!/usr/bin/env python3
import plistlib
import json
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch
import subprocess

m = runpy.run_path(str(Path(__file__).with_name('slice-host-monitor.py')))


class Tests(unittest.TestCase):
    def test_panic_internal_time_and_privacy(self):
        text = json.dumps({'timestamp':'1976-04-01'})+'\n'+json.dumps({
            'panicString':'watchdog timeout\nCalendar: 0x6ad1f29c 0x0\nCompressor Info: BAD\nsecret process dump',
            'private':'secret'})
        row = m['panic_summary'](text)
        self.assertEqual(row['internal_calendar_utc'], '2026-10-16T09:47:08+00:00')
        self.assertEqual(row['reason'], 'watchdog timeout')
        self.assertNotIn('secret', str(row))

    def test_power_allowlist(self):
        blob = plistlib.dumps([{'Voltage':12605, 'Amperage':-251,
            'ExternalConnected':True,'Serial':'SECRET',
            'AdapterDetails':{'Watts':94,'SerialNumber':'SECRET'}}])
        row = m['power_fields'](blob)
        self.assertEqual(row['Amperage'], -251)
        self.assertEqual(row['adapter_reported'], {'Watts':94})
        self.assertNotIn('SECRET', str(row))

    def test_empty_is_unknown(self):
        self.assertEqual(m['power_fields'](plistlib.dumps([])), {'available':False})

    def test_process_names_not_paths_or_argv(self):
        row = m['processes']('1 500 2.5 /Users/private/Unity\n2 600 1 /usr/bin/other\nbad')
        self.assertEqual(row['top_rss'][0]['pid'], 2)
        self.assertEqual(row['workload_processes'][0]['executable'], 'Unity')
        self.assertNotIn('/Users', str(row))

    def test_timeout_bounded_and_redacted(self):
        with patch('subprocess.run', side_effect=subprocess.TimeoutExpired(['secret'], 3)):
            self.assertEqual(m['run'](['anything']), {'error':'TimeoutExpired'})

    def test_nonzero_not_success(self):
        with patch('subprocess.run', return_value=subprocess.CompletedProcess([], 1, b'', b'secret')):
            self.assertEqual(m['run'](['anything']), {'error':'exit','exit_code':1})


if __name__ == '__main__':
    unittest.main()

