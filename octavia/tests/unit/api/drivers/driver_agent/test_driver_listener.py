#    Copyright 2018 Rackspace, US Inc.
#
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
import errno
import socket
import time
from unittest import mock

from oslo_config import cfg
from oslo_serialization import jsonutils

from octavia.api.drivers.driver_agent import driver_listener
import octavia.tests.unit.base as base

CONF = cfg.CONF


class TestDriverListener(base.TestCase):

    def setUp(self):
        super().setUp()

    def _wait_until_called(self, mock_to_be_called):
        """Wait for up to 1 sec for the given mock to be called."""
        for _ in range(10):
            if mock_to_be_called.call_count > 0:
                break
            time.sleep(.1)

    @mock.patch('octavia.api.drivers.driver_agent.driver_listener.memoryview')
    def test_recv(self, mock_memoryview):
        # TEST_STRING len() is 15
        TEST_STRING = '{"test": "msg"}'
        ref_object = jsonutils.loads(TEST_STRING)

        mock_recv_socket = mock.MagicMock()
        mock_recv = mock.MagicMock()
        mock_recv.side_effect = [b'1', b'5', b'\n']
        mock_recv_socket.recv = mock_recv
        mock_recv_socket.recv_into.return_value = 15
        mock_mv_buffer = mock.MagicMock()
        mock_tobytes = mock.MagicMock()
        mock_tobytes.return_value = TEST_STRING
        mock_mv_buffer.tobytes = mock_tobytes
        mock_memoryview.return_value = mock_mv_buffer

        result = driver_listener._recv(mock_recv_socket)

        self.assertEqual(ref_object, result)
        calls = [mock.call(1), mock.call(1), mock.call(1)]
        mock_recv.assert_has_calls(calls)
        mock_memoryview.assert_called_once_with(bytearray(15))
        mock_recv_socket.recv_into.assert_called_once_with(mock_mv_buffer[0:],
                                                           15)

    def test_recv_peer_disconnects_in_the_size(self):
        mock_recv_socket = mock.MagicMock()
        mock_recv_socket.recv.side_effect = [b'1', b'']

        self.assertRaises(ConnectionError,
                          driver_listener._recv, mock_recv_socket)
        mock_recv_socket.recv_into.assert_not_called()

    def test_recv_peer_disconnects_before_the_size(self):
        mock_recv_socket = mock.MagicMock()
        mock_recv_socket.recv.side_effect = [b'']

        self.assertRaises(ConnectionError,
                          driver_listener._recv, mock_recv_socket)
        mock_recv_socket.recv.assert_called_once_with(1)
        mock_recv_socket.recv_into.assert_not_called()

    def test_recv_peer_disconnects_in_the_payload(self):
        mock_recv_socket = mock.MagicMock()
        mock_recv_socket.recv.side_effect = [b'2', b'\n']
        mock_recv_socket.recv_into.side_effect = [0]

        self.assertRaises(ConnectionError,
                          driver_listener._recv, mock_recv_socket)

    def test_recv_peer_disconnects_after_partial_payload(self):
        mock_recv_socket = mock.MagicMock()
        mock_recv_socket.recv.side_effect = [b'2', b'\n']
        mock_recv_socket.recv_into.side_effect = [1, 0]

        self.assertRaises(ConnectionError,
                          driver_listener._recv, mock_recv_socket)
        self.assertEqual(2, mock_recv_socket.recv_into.call_count)

    def test_recv_fragmented_payload(self):
        mock_recv_socket = mock.MagicMock()
        mock_recv_socket.recv.side_effect = [b'2', b'\n']
        fragments = iter((b'{', b'}'))

        def recv_into(buffer, size):
            fragment = next(fragments)
            buffer[:len(fragment)] = fragment
            return len(fragment)

        mock_recv_socket.recv_into.side_effect = recv_into

        self.assertEqual({}, driver_listener._recv(mock_recv_socket))
        self.assertEqual(2, mock_recv_socket.recv_into.call_count)

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_StatusRequestHandler_handle(self, mock_recv, mock_driverupdater):
        TEST_OBJECT = {"test": "msg"}
        mock_recv.return_value = 'bogus'
        mock_updater = mock.MagicMock()
        mock_update_loadbalancer_status = mock.MagicMock()
        mock_update_loadbalancer_status.return_value = TEST_OBJECT
        mock_updater.update_loadbalancer_status = (
            mock_update_loadbalancer_status)
        mock_driverupdater.return_value = mock_updater
        mock_request = mock.MagicMock()
        mock_send = mock.MagicMock()
        mock_sendall = mock.MagicMock()
        mock_request.send = mock_send
        mock_request.sendall = mock_sendall

        StatusRequestHandler = driver_listener.StatusRequestHandler(
            mock_request, 'bogus', 'bogus')
        StatusRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_update_loadbalancer_status.assert_called_with('bogus')
        mock_send.assert_called_with(b'15\n')
        mock_sendall.assert_called_with(
            jsonutils.dumps(TEST_OBJECT).encode('utf-8'))

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_StatusRequestHandler_handle_recv_timeout(self, mock_recv,
                                                      mock_driverupdater):
        TEST_OBJECT = {"test": "msg"}
        mock_recv.side_effect = socket.timeout
        mock_updater = mock.MagicMock()
        mock_update_loadbalancer_status = mock.MagicMock()
        mock_update_loadbalancer_status.return_value = TEST_OBJECT
        mock_updater.update_loadbalancer_status = (
            mock_update_loadbalancer_status)
        mock_driverupdater.return_value = mock_updater
        mock_request = mock.MagicMock()

        StatusRequestHandler = driver_listener.StatusRequestHandler(
            mock_request, 'bogus', 'bogus')
        StatusRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_update_loadbalancer_status.assert_not_called()

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_StatusRequestHandler_handle_send_timeout(self, mock_recv,
                                                      mock_driverupdater):
        TEST_OBJECT = {"test": "msg"}
        mock_recv.return_value = 'bogus'
        mock_updater = mock.MagicMock()
        mock_update_loadbalancer_status = mock.MagicMock()
        mock_update_loadbalancer_status.return_value = TEST_OBJECT
        mock_updater.update_loadbalancer_status = (
            mock_update_loadbalancer_status)
        mock_driverupdater.return_value = mock_updater
        mock_request = mock.MagicMock()
        mock_send = mock.MagicMock()
        mock_send.side_effect = socket.timeout
        mock_sendall = mock.MagicMock()
        mock_request.send = mock_send
        mock_request.sendall = mock_sendall

        StatusRequestHandler = driver_listener.StatusRequestHandler(
            mock_request, 'bogus', 'bogus')
        StatusRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_update_loadbalancer_status.assert_called_with('bogus')
        mock_send.assert_called_with(b'15\n')
        mock_sendall.assert_not_called()

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_StatsRequestHandler_handle(self, mock_recv, mock_driverupdater):
        TEST_OBJECT = {"test": "msg"}
        mock_recv.return_value = 'bogus'
        mock_updater = mock.MagicMock()
        mock_update_listener_stats = mock.MagicMock()
        mock_update_listener_stats.return_value = TEST_OBJECT
        mock_updater.update_listener_statistics = (mock_update_listener_stats)
        mock_driverupdater.return_value = mock_updater
        mock_request = mock.MagicMock()
        mock_send = mock.MagicMock()
        mock_sendall = mock.MagicMock()
        mock_request.send = mock_send
        mock_request.sendall = mock_sendall

        StatsRequestHandler = driver_listener.StatsRequestHandler(
            mock_request, 'bogus', 'bogus')
        StatsRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_update_listener_stats.assert_called_with('bogus')
        mock_send.assert_called_with(b'15\n')
        mock_sendall.assert_called_with(jsonutils.dump_as_bytes(TEST_OBJECT))

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_StatsRequestHandler_handle_recv_timeout(self, mock_recv,
                                                     mock_driverupdater):
        TEST_OBJECT = {"test": "msg"}
        mock_recv.side_effect = socket.timeout
        mock_updater = mock.MagicMock()
        mock_update_listener_stats = mock.MagicMock()
        mock_update_listener_stats.return_value = TEST_OBJECT
        mock_updater.update_listener_statistics = (mock_update_listener_stats)
        mock_driverupdater.return_value = mock_updater
        mock_request = mock.MagicMock()

        StatsRequestHandler = driver_listener.StatsRequestHandler(
            mock_request, 'bogus', 'bogus')
        StatsRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_update_listener_stats.assert_not_called()

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_StatsRequestHandler_handle_send_timeout(self, mock_recv,
                                                     mock_driverupdater):
        TEST_OBJECT = {"test": "msg"}
        mock_recv.return_value = 'bogus'
        mock_updater = mock.MagicMock()
        mock_update_listener_stats = mock.MagicMock()
        mock_update_listener_stats.return_value = TEST_OBJECT
        mock_updater.update_listener_statistics = (mock_update_listener_stats)
        mock_driverupdater.return_value = mock_updater
        mock_request = mock.MagicMock()
        mock_send = mock.MagicMock()
        mock_send.side_effect = socket.timeout
        mock_sendall = mock.MagicMock()
        mock_request.send = mock_send
        mock_request.sendall = mock_sendall

        StatsRequestHandler = driver_listener.StatsRequestHandler(
            mock_request, 'bogus', 'bogus')
        StatsRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_update_listener_stats.assert_called_with('bogus')
        mock_send.assert_called_with(b'15\n')
        mock_sendall.assert_not_called()

    @mock.patch('octavia.api.drivers.driver_agent.driver_get.'
                'process_get')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_GetRequestHandler_handle(self, mock_recv, mock_process_get):
        TEST_OBJECT = {"test": "msg"}

        mock_recv.return_value = 'bogus'

        mock_process_get.return_value = TEST_OBJECT
        mock_request = mock.MagicMock()
        mock_send = mock.MagicMock()
        mock_sendall = mock.MagicMock()
        mock_request.send = mock_send
        mock_request.sendall = mock_sendall

        GetRequestHandler = driver_listener.GetRequestHandler(
            mock_request, 'bogus', 'bogus')
        GetRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_process_get.assert_called_with('bogus')

        mock_send.assert_called_with(b'15\n')
        mock_sendall.assert_called_with(jsonutils.dump_as_bytes(TEST_OBJECT))

    @mock.patch('octavia.api.drivers.driver_agent.driver_get.'
                'process_get')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_GetRequestHandler_handle_recv_timeout(self, mock_recv,
                                                   mock_process_get):
        TEST_OBJECT = {"test": "msg"}

        mock_recv.side_effect = socket.timeout

        mock_process_get.return_value = TEST_OBJECT
        mock_request = mock.MagicMock()

        GetRequestHandler = driver_listener.GetRequestHandler(
            mock_request, 'bogus', 'bogus')
        GetRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_process_get.assert_not_called()

    @mock.patch('octavia.api.drivers.driver_agent.driver_get.'
                'process_get')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener._recv')
    def test_GetRequestHandler_handle_send_timeout(self, mock_recv,
                                                   mock_process_get):
        TEST_OBJECT = {"test": "msg"}

        mock_recv.return_value = 'bogus'

        mock_process_get.return_value = TEST_OBJECT
        mock_request = mock.MagicMock()
        mock_send = mock.MagicMock()
        mock_send.side_effect = socket.timeout
        mock_sendall = mock.MagicMock()
        mock_request.send = mock_send
        mock_request.sendall = mock_sendall

        GetRequestHandler = driver_listener.GetRequestHandler(
            mock_request, 'bogus', 'bogus')
        GetRequestHandler.handle()

        mock_recv.assert_called_with(mock_request)
        mock_process_get.assert_called_with('bogus')

        mock_send.assert_called_with(b'15\n')
        mock_sendall.assert_not_called()

    @mock.patch('os.remove')
    def test_cleanup_socket_file(self, mock_remove):
        mock_remove.side_effect = [mock.DEFAULT, OSError,
                                   OSError(errno.ENOENT, 'no_file')]
        driver_listener._cleanup_socket_file('fake_filename')
        mock_remove.assert_called_once_with('fake_filename')

        self.assertRaises(OSError, driver_listener._cleanup_socket_file,
                          'fake_filename')
        # Make sure we just pass if the file was not found
        driver_listener._cleanup_socket_file('fake_filename')

    def _listener_serves(self, listener, path, handler, workers, timeout):
        exit_event = mock.Mock()
        with mock.patch.object(driver_listener, '_cleanup_socket_file') as (
                cleanup), mock.patch.object(
                    driver_listener.worker_pool, 'WorkerPool') as pool:
            listener(exit_event)
        pool.assert_called_once_with(path, handler, workers, timeout)
        self.assertEqual(
            [mock.call.start(), mock.call.watch(exit_event),
             mock.call.stop()], pool.return_value.mock_calls)
        self.assertEqual([mock.call(path)] * 2, cleanup.mock_calls)

    @mock.patch('octavia.api.drivers.driver_agent.event_relay.EventRelay')
    def test_status_listener(self, mock_relay):
        self._listener_serves(
            driver_listener.status_listener,
            CONF.driver_agent.status_socket_path,
            driver_listener.StatusRequestHandler,
            CONF.driver_agent.status_workers,
            CONF.driver_agent.status_request_timeout)

    def test_stats_listener(self):
        self._listener_serves(
            driver_listener.stats_listener,
            CONF.driver_agent.stats_socket_path,
            driver_listener.StatsRequestHandler,
            CONF.driver_agent.stats_workers,
            CONF.driver_agent.stats_request_timeout)

    def test_get_listener(self):
        self._listener_serves(
            driver_listener.get_listener,
            CONF.driver_agent.get_socket_path,
            driver_listener.GetRequestHandler,
            CONF.driver_agent.get_workers,
            CONF.driver_agent.get_request_timeout)

    @mock.patch('octavia.api.drivers.driver_agent.event_relay.EventRelay')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener.'
                '_cleanup_socket_file')
    @mock.patch('octavia.api.drivers.driver_agent.worker_pool.WorkerPool')
    def test_the_event_relay_outlives_the_workers(self, mock_pool,
                                                  mock_cleanup, mock_relay):
        calls = mock.Mock()
        calls.attach_mock(mock_relay.return_value.start, 'relay_start')
        calls.attach_mock(mock_relay.return_value.stop, 'relay_stop')
        calls.attach_mock(mock_pool.return_value.start, 'workers_start')
        calls.attach_mock(mock_pool.return_value.stop, 'workers_stop')

        driver_listener.status_listener(mock.MagicMock())

        self.assertEqual(
            ['relay_start', 'workers_start', 'workers_stop', 'relay_stop'],
            [c[0] for c in calls.mock_calls])

    @mock.patch('octavia.api.drivers.driver_agent.event_relay.EventRelay')
    @mock.patch('octavia.api.drivers.driver_agent.driver_listener.'
                '_cleanup_socket_file')
    @mock.patch('octavia.api.drivers.driver_agent.worker_pool.WorkerPool')
    def test_a_failed_status_listener_stops_the_relay(
            self, mock_pool, mock_cleanup, mock_relay):
        mock_pool.return_value.start.side_effect = OSError('address in use')
        self.assertRaises(OSError, driver_listener.status_listener,
                          mock.MagicMock())
        mock_pool.return_value.stop.assert_called_once_with()
        mock_relay.return_value.stop.assert_called_once_with()
