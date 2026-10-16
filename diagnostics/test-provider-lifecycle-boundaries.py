"""Characterize ae751f7 stream boundaries without a network/model or source edits.

Extracts the exact method and exception definitions from the deployed-checkout
commit in the local Git object store. Fake transport controls headers/body timing.
These are characterization checks, not assertions that this is desired policy.
They do NOT prove real provider cancellation, queue fairness or client recovery.
"""
import ast
import asyncio
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import time
import types
import typing
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
REV = 'ae751f7c3be3f68d08f465d6679225d15607fcab'
source = subprocess.check_output(['git', '-C', os.environ.get('SERVICES_REPO', str(ROOT/'samcloud/repos/services-stream-usage')),
                                  'show', REV+':ollama/ollama_client.py'], text=True)
tree = ast.parse(source)
definitions = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name in ('OllamaStalled', 'OllamaRequestTimeout')]
client = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'OllamaClient')
method = next(n for n in client.body if isinstance(n, ast.AsyncFunctionDef) and n.name == '_stream_with_deadlines')
definitions.append(method)
config = types.SimpleNamespace(OLLAMA_GENERATE_TIMEOUT=.08, OLLAMA_STALL_TIMEOUT=.03,
                               OLLAMA_FIRST_TOKEN_RATE_TPS=0, OLLAMA_FIRST_TOKEN_QUEUE_ALLOWANCE_S=0,
                               OLLAMA_FIRST_TOKEN_MARGIN_S=0,
                               ollama_first_token_deadline=lambda _: config.OLLAMA_GENERATE_TIMEOUT)
env = {'Optional': typing.Optional, 'time': time, 'json': json, 'config': config,
       'log': logging.getLogger('lifecycle-test')}
exec(compile(ast.Module(body=definitions, type_ignores=[]), REV, 'exec'), env)

class Transport:
    def __init__(self, header_delay=0, chunks=()):
        self.header_delay = header_delay
        self.chunks = chunks
        self.closed = False
        self.entered = asyncio.Event()
    async def __aenter__(self):
        self.entered.set()
        await asyncio.sleep(self.header_delay)
        return self
    async def __aexit__(self, *_): pass
    def post(self, *a, **kw):
        self.timeout = kw['timeout']
        return self
    def raise_for_status(self): pass
    @property
    def content(self): return self
    async def __aiter__(self):
        for delay in self.chunks:
            await asyncio.sleep(delay)
            yield b'{"response":"x"}\n'
    async def close(self): self.closed = True

class Boundaries(unittest.IsolatedAsyncioTestCase):
    async def collect(self, transport):
        fake = types.SimpleNamespace(ClientSession=lambda: transport,
                                     ClientTimeout=lambda **kw: kw)
        with patch.dict(sys.modules, {'aiohttp': fake}):
            return [c async for c in env['_stream_with_deadlines'](
                types.SimpleNamespace(base_url='http://unused'), '/api/chat', {'model':'fake'}, None)]

    async def test_headers_wait_outside_custom_budget(self):
        transport = Transport(header_delay=.16, chunks=[0])
        started = time.monotonic()
        result = await asyncio.wait_for(self.collect(transport), timeout=2)
        self.assertEqual(len(result), 1)
        self.assertGreater(time.monotonic()-started, config.OLLAMA_GENERATE_TIMEOUT)
        self.assertIsNone(transport.timeout['total'])
        self.assertTrue(transport.closed)

    async def test_first_body_wait_is_bounded(self):
        transport = Transport(chunks=[.3])
        with self.assertRaises(env['OllamaRequestTimeout']):
            await self.collect(transport)
        self.assertTrue(transport.closed)

    async def test_inter_chunk_silence_is_distinct(self):
        transport = Transport(chunks=[0, .3])
        with self.assertRaises(env['OllamaStalled']) as caught:
            await self.collect(transport)
        self.assertEqual(caught.exception.phase, 'inter_token')
        self.assertEqual(caught.exception.tokens, 1)
        self.assertTrue(transport.closed)

    async def test_progress_does_not_reset_whole_budget(self):
        transport = Transport(chunks=[.01]*30)
        with self.assertRaises(env['OllamaRequestTimeout']) as caught:
            await self.collect(transport)
        self.assertGreater(caught.exception.tokens, 0)
        self.assertTrue(transport.closed)

    async def test_cancellation_during_headers_closes_transport(self):
        transport = Transport(header_delay=10)
        task = asyncio.create_task(self.collect(transport))
        await transport.entered.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError): await task
        self.assertTrue(transport.closed)

if __name__ == '__main__':
    unittest.main(verbosity=2)

