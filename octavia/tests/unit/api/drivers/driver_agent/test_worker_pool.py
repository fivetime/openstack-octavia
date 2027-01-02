#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

import os
import signal
import socket
import socketserver
import threading
import time

import fixtures

from octavia.api.drivers.driver_agent import worker_pool
import octavia.tests.unit.base as base


class _Answer(socketserver.BaseRequestHandler):
    """Answers with what it was sent and the process that answers."""

    def handle(self):
        data = self.request.recv(64)
        if data == b'fail':
            raise ValueError('asked to fail')
        if data == b'slow':
            time.sleep(0.5)
        self.request.sendall(b'%s %d' % (data, os.getpid()))


class TestWorkerPool(base.TestCase):

    def setUp(self):
        super().setUp()
        self.path = os.path.join(self.useFixture(fixtures.TempDir()).path,
                                 'test.sock')

    def _pool(self, workers=2, timeout=5):
        pool = worker_pool.WorkerPool(self.path, _Answer, workers, timeout)
        pool.start()
        self.addCleanup(pool.stop)
        return pool

    def _connect(self):
        peer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(peer.close)
        peer.settimeout(10)
        peer.connect(self.path)
        return peer

    def _ask(self, data=b'hi'):
        peer = self._connect()
        peer.sendall(data)
        return peer.recv(64)

    def _worker(self, data=b'hi'):
        return int(self._ask(data).split()[-1])

    def test_the_same_processes_answer_request_after_request(self):
        self._pool(workers=2)
        workers = {self._worker() for _ in range(20)}
        self.assertLessEqual(len(workers), 2)
        self.assertNotIn(os.getpid(), workers)

    def test_as_many_requests_are_served_at_once_as_there_are_workers(self):
        self._pool(workers=2)
        peers = [self._connect() for _ in range(3)]
        for peer in peers:
            peer.sendall(b'slow')
        workers = {int(peer.recv(64).split()[-1]) for peer in peers}
        self.assertEqual(2, len(workers))

    def test_a_request_that_fails_leaves_its_worker_serving(self):
        self._pool(workers=1)
        worker = self._worker()
        self.assertEqual(b'', self._ask(b'fail'))
        self.assertEqual(worker, self._worker())

    def test_a_peer_that_sends_nothing_does_not_keep_a_worker(self):
        self._pool(workers=1, timeout=0.2)
        self._connect()
        self.assertEqual(b'hi', self._ask().split()[0])

    def test_a_worker_that_ended_is_replaced(self):
        pool = self._pool(workers=1)
        first = self._worker()
        exit_event = threading.Event()
        self.addCleanup(exit_event.set)
        threading.Thread(target=pool.watch, args=(exit_event,),
                         daemon=True).start()
        os.kill(first, signal.SIGKILL)
        self.assertNotEqual(first, self._worker())

    def test_stop_lets_the_request_in_hand_be_answered(self):
        pool = self._pool(workers=1)
        peer = self._connect()
        peer.sendall(b'slow')
        time.sleep(0.1)
        pool.stop()
        self.assertEqual(b'slow', peer.recv(64).split()[0])
        self.assertRaises(OSError, self._connect)
