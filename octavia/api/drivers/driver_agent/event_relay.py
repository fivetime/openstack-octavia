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

"""Relay lifecycle events from forked status handlers to one sender.

Status updates are handled in children forked per request that leave with
os._exit, so they cannot own a notifier: the Kafka driver sends
asynchronously and whatever is still buffered when a child exits is lost.
Children hand each event over a datagram socket to the status listener
process, where one long-lived sender delivers them in arrival order.
"""

import queue
import socket
import threading

from oslo_config import cfg
from oslo_log import log as logging
import oslo_messaging as messaging
from oslo_serialization import jsonutils

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

PUBLISHER_ID = 'octavia.driver_agent'
# Events are about a kilobyte; anything near this is not an event.
MAX_EVENT_BYTES = 64 * 1024
# A handler waits at most this long for room in the socket buffer.
HANDOFF_TIMEOUT = 2
QUEUE_SIZE = 10000
STOP_TIMEOUT = 10

_STOP = object()
_RELAY = None
_DIRECT_NOTIFIER = None


def _notifier():
    return messaging.Notifier(messaging.get_notification_transport(CONF),
                              publisher_id=PUBLISHER_ID)


def publish(context, event_type, payload):
    """Hand an event to the running relay, or send it directly."""
    global _DIRECT_NOTIFIER
    relay = _RELAY
    if relay is not None:
        relay.hand_off(context, event_type, payload)
        return
    if _DIRECT_NOTIFIER is None:
        _DIRECT_NOTIFIER = _notifier()
    _DIRECT_NOTIFIER.info(context, event_type, payload)


class EventRelay:

    def __init__(self, queue_size=QUEUE_SIZE):
        self._inbox, self._outbox = socket.socketpair(socket.AF_UNIX,
                                                      socket.SOCK_DGRAM)
        self._outbox.settimeout(HANDOFF_TIMEOUT)
        self._queue = queue.Queue(maxsize=queue_size)
        self._notifier = None
        self._receiver = threading.Thread(
            target=self._receive, name='event-relay-receiver', daemon=True)
        self._sender = threading.Thread(
            target=self._send, name='event-relay-sender', daemon=True)

    def start(self):
        global _RELAY
        self._receiver.start()
        self._sender.start()
        _RELAY = self

    def stop(self, timeout=STOP_TIMEOUT):
        """Deliver what is queued, then flush and close the transport.

        Call after the forked handlers have exited.
        """
        global _RELAY
        _RELAY = None
        # An empty datagram tells the receiver no more events follow.
        self._outbox.send(b'')
        self._sender.join(timeout)
        if self._sender.is_alive():
            LOG.warning('Lifecycle events still unsent after %s seconds '
                        'are lost.', timeout)
        self._receiver.join(1)
        self._inbox.close()
        self._outbox.close()

    def hand_off(self, context, event_type, payload):
        """Called in a forked handler: pass the event to the sender."""
        data = jsonutils.dump_as_bytes({'context': context,
                                        'event_type': event_type,
                                        'payload': payload})
        if not data or len(data) > MAX_EVENT_BYTES:
            raise ValueError(f'event of {len(data)} bytes')
        self._outbox.send(data)

    def _receive(self):
        while True:
            data = self._inbox.recv(MAX_EVENT_BYTES)
            if not data:
                self._queue.put(_STOP)
                return
            try:
                event = jsonutils.loads(data)
                self._queue.put_nowait(event)
            except queue.Full:
                LOG.warning('Dropped %(event)s for %(id)s: %(count)d '
                            'lifecycle events are waiting to be sent.',
                            {'event': event['event_type'],
                             'id': event['payload'].get('id'),
                             'count': self._queue.qsize()})
            except Exception as e:
                LOG.warning('Dropped an unreadable lifecycle event: %s', e)

    def _send(self):
        while True:
            event = self._queue.get()
            if event is _STOP:
                break
            try:
                if self._notifier is None:
                    self._notifier = _notifier()
                self._notifier.info(event['context'], event['event_type'],
                                    event['payload'])
            except Exception as e:
                LOG.warning('Could not send %(event)s for %(id)s: %(err)s',
                            {'event': event['event_type'],
                             'id': event['payload'].get('id'), 'err': e})
        if self._notifier is not None:
            try:
                self._notifier.transport.cleanup()
            except Exception as e:
                LOG.warning('Could not flush lifecycle events: %s', e)
