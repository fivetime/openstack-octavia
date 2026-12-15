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
import threading
from unittest import mock

from octavia.api.drivers.driver_agent import event_relay
import octavia.tests.unit.base as base


def _event(n):
    return ({'project_id': 'p'}, 'octavia.member.update.end',
            {'id': f'm{n}', 'weight': n})


class TestEventRelay(base.TestCase):

    def setUp(self):
        super().setUp()
        notifier = mock.patch.object(event_relay, '_notifier')
        self.notifier = notifier.start().return_value
        self.addCleanup(notifier.stop)
        self.addCleanup(setattr, event_relay, '_RELAY', None)
        self.addCleanup(setattr, event_relay, '_DIRECT_NOTIFIER', None)

    def _relay(self, **kwargs):
        relay = event_relay.EventRelay(**kwargs)
        relay.start()
        return relay

    def test_events_from_an_exiting_child_are_delivered_in_order(self):
        relay = self._relay()
        pid = os.fork()
        if pid == 0:
            # Leave the way a forked status handler does.
            code = 0
            try:
                for n in range(3):
                    event_relay.publish(*_event(n))
            except BaseException:
                code = 1
            os._exit(code)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(0, os.waitstatus_to_exitcode(status))

        relay.stop()

        self.assertEqual([mock.call(*_event(n)) for n in range(3)],
                         self.notifier.info.call_args_list)
        self.notifier.transport.cleanup.assert_called_once_with()

    def test_publish_hands_off_to_the_running_relay(self):
        relay = self._relay()
        event_relay.publish(*_event(1))
        relay.stop()
        self.notifier.info.assert_called_once_with(*_event(1))
        self.assertIsNone(event_relay._RELAY)

    def test_publish_without_a_relay_sends_directly(self):
        event_relay.publish(*_event(1))
        self.notifier.info.assert_called_once_with(*_event(1))

    def test_a_failed_send_does_not_stop_the_sender(self):
        self.notifier.info.side_effect = [Exception('bus down'), None]
        relay = self._relay()
        with mock.patch.object(event_relay.LOG, 'warning') as warning:
            event_relay.publish(*_event(1))
            event_relay.publish(*_event(2))
            relay.stop()
        self.assertEqual(2, self.notifier.info.call_count)
        self.assertIn('Could not send', warning.call_args_list[0][0][0])

    def test_events_beyond_the_queue_are_dropped(self):
        sending = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def _slow(*args):
            sending.set()
            release.wait(5)
        self.notifier.info.side_effect = _slow
        relay = self._relay(queue_size=1)
        event_relay.publish(*_event(1))
        self.assertTrue(sending.wait(5))
        dropped = threading.Event()
        with mock.patch.object(event_relay.LOG, 'warning') as warning:
            warning.side_effect = lambda *args: dropped.set()
            event_relay.publish(*_event(2))
            event_relay.publish(*_event(3))
            self.assertTrue(dropped.wait(5))
        self.assertIn('Dropped', warning.call_args[0][0])
        release.set()
        relay.stop()
        self.assertEqual([mock.call(*_event(1)), mock.call(*_event(2))],
                         self.notifier.info.call_args_list)

    def test_a_stuck_sender_does_not_hold_the_stop(self):
        release = threading.Event()
        self.addCleanup(release.set)
        self.notifier.info.side_effect = lambda *args: release.wait(5)
        relay = self._relay()
        event_relay.publish(*_event(1))
        with mock.patch.object(event_relay.LOG, 'warning') as warning:
            relay.stop(timeout=0.1)
        self.assertIn('unsent', warning.call_args[0][0])

    def test_an_oversized_event_is_refused(self):
        relay = self._relay()
        self.addCleanup(relay.stop)
        context, event_type, payload = _event(1)
        payload['description'] = 'x' * event_relay.MAX_EVENT_BYTES
        self.assertRaises(ValueError, event_relay.publish,
                          context, event_type, payload)
