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
"""Worker processes that stay and serve the requests of one socket.

A process forked for each request opened a database connection of its own,
which cost more than the request did. The workers keep theirs.
"""

import os
import select
import socket

from oslo_log import log as logging

LOG = logging.getLogger(__name__)

BACKLOG = 128
WATCH_INTERVAL = 1


class WorkerPool:

    def __init__(self, path, handler, workers, timeout):
        self._path = path
        self._handler = handler
        self._workers = workers
        self._timeout = timeout
        self._socket = None
        self._stop_read = None
        self._stop_write = None
        self._pids = []

    def start(self):
        self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._socket.bind(self._path)
        self._socket.listen(BACKLOG)
        # Several workers wake up for one connection; only one gets it.
        self._socket.setblocking(False)
        # Closed at stop, or with this process: the workers see it and end.
        self._stop_read, self._stop_write = os.pipe()
        for _ in range(self._workers):
            self._pids.append(self._fork())

    def watch(self, exit_event):
        """Until the event is set, replace the workers that ended."""
        while not exit_event.wait(WATCH_INTERVAL):
            for pid in list(self._pids):
                ended, status = os.waitpid(pid, os.WNOHANG)
                if not ended:
                    continue
                LOG.warning('Worker %(pid)s of %(path)s ended with status '
                            '%(status)s, starting another.',
                            {'pid': pid, 'path': self._path,
                             'status': status})
                self._pids.remove(pid)
                self._pids.append(self._fork())

    def stop(self):
        """Let the workers finish the request they have, and end."""
        if self._stop_write is not None:
            os.close(self._stop_write)
            self._stop_write = None
        for pid in self._pids:
            try:
                os.waitpid(pid, 0)
            except ChildProcessError:
                pass
        self._pids = []
        if self._stop_read is not None:
            os.close(self._stop_read)
            self._stop_read = None
        if self._socket is not None:
            self._socket.close()
            self._socket = None

    def _fork(self):
        pid = os.fork()
        if pid:
            return pid
        status = 1
        try:
            os.close(self._stop_write)
            self._serve()
            status = 0
        except BaseException:
            LOG.exception('Worker of %s failed.', self._path)
        finally:
            os._exit(status)

    def _serve(self):
        while True:
            readable, _, _ = select.select(
                [self._socket, self._stop_read], [], [])
            if self._stop_read in readable:
                return
            try:
                request, address = self._socket.accept()
            except (BlockingIOError, InterruptedError):
                continue
            with request:
                # A peer that stays silent must not keep the worker.
                request.settimeout(self._timeout)
                try:
                    self._handler(request, address, self)
                except Exception:
                    LOG.exception('Request of %s failed.', self._path)
