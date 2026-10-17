"""Characterize the observed ae751f7 auto-load defect, entirely offline.

Passing means the pinned defect was reproduced, NOT that a fix is qualified.
The exact resolver/handler are extracted from Git; the provider is fake.
No production imports, credentials, network, leases or model loads are used.
"""
import ast
import asyncio
import logging
import os
from pathlib import Path
import subprocess
import threading
import types
import unittest

ROOT = Path(__file__).resolve().parents[2]
REV = 'ae751f7c3be3f68d08f465d6679225d15607fcab'
REPO = os.environ.get('SERVICES_REPO', str(ROOT/'samcloud/repos/services-inference-arbitration'))
source = subprocess.check_output(['git', '-C', REPO, 'show', REV+':ollama/server.py'], text=True)
nodes = [n for n in ast.parse(source).body if isinstance(n, ast.AsyncFunctionDef)
         and n.name in ('_resolve_model', 'chat_completions')]
for node in nodes:
    node.decorator_list = []

class HTTPError(Exception):
    def __init__(self, status_code, detail):
        self.status_code, self.detail = status_code, detail

class LoadBoundary(unittest.IsolatedAsyncioTestCase):
    def resolver(self, load):
        env = dict(asyncio=asyncio, ChatRequest=object, Request=object,
                   HTTPException=HTTPError, match_exo_tier=lambda _: False,
                   match_vlm_model=lambda _: False,
                   log=logging.getLogger('load-characterization'),
                   capacity=types.SimpleNamespace(DeviceInUse=KeyError, InsufficientCapacity=ValueError),
                   mgr=types.SimpleNamespace(models={}, load_ollama_model=load,
                       ollama=types.SimpleNamespace(list_models=lambda: [{'name':'fake-model'}])))
        exec(compile(ast.Module(body=nodes, type_ignores=[]), REV, 'exec'), env)
        return env

    async def test_pinned_resolver_blocks_loop_while_load_waits(self):
        loop = asyncio.get_running_loop()
        tick = threading.Event()
        observed = []
        def load(_):
            loop.call_soon_threadsafe(tick.set)
            observed.append(tick.wait(.08))
            return 'loaded'
        env = self.resolver(load)
        self.assertEqual(await env['_resolve_model']('fake-model'), 'loaded')
        self.assertEqual(observed, [False])
        await asyncio.sleep(0)
        self.assertTrue(tick.is_set())

    async def test_control_worker_wait_allows_loop_tick(self):
        loop = asyncio.get_running_loop()
        tick = threading.Event()
        def load():
            loop.call_soon_threadsafe(tick.set)
            return tick.wait(2)
        self.assertTrue(await asyncio.to_thread(load))

    async def test_known_model_load_timeout_is_misreported_as_404(self):
        def load(_):
            raise TimeoutError('timed out')
        env = self.resolver(load)
        with self.assertLogs('load-characterization', level='ERROR'):
            with self.assertRaises(HTTPError) as caught:
                await env['chat_completions'](types.SimpleNamespace(model='fake-model'))
        self.assertEqual(caught.exception.status_code, 404)
        self.assertIn('not available', caught.exception.detail)

if __name__ == '__main__':
    unittest.main(verbosity=2)
