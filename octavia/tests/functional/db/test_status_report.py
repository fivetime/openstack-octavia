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

from unittest import mock

from oslo_config import cfg
from oslo_config import fixture as oslo_fixture
from oslo_utils import uuidutils
import sqlalchemy as sa

from octavia.api.drivers.driver_agent import driver_updater
from octavia.common import constants
from octavia.db import models
from octavia.db import repositories
from octavia.tests.functional.db import base


class TestStatusReport(base.OctaviaDBTestBase):
    """What a status report of a provider reads and announces."""

    def setUp(self):
        super().setUp()
        self.conf = self.useFixture(oslo_fixture.Config(cfg.CONF))
        self.conf.config(group='api_settings',
                         auth_strategy=constants.TESTING)
        self.repos = repositories.Repositories()
        self.project_id = uuidutils.generate_uuid()
        self.ids = {name: uuidutils.generate_uuid() for name in (
            'loadbalancers', 'listeners', 'pools', 'members',
            'healthmonitors', 'l7policies', 'l7rules')}
        self.repos.load_balancer.create(
            self.session, id=self.ids['loadbalancers'], provider='incus',
            **self._common())
        self.repos.vip.create(
            self.session, load_balancer_id=self.ids['loadbalancers'],
            ip_address='192.0.2.10', port_id='vip-port')
        self.repos.listener.create(
            self.session, id=self.ids['listeners'], protocol_port=80,
            protocol=constants.PROTOCOL_HTTP, connection_limit=1,
            load_balancer_id=self.ids['loadbalancers'], **self._common())
        self.repos.pool.create(
            self.session, id=self.ids['pools'],
            load_balancer_id=self.ids['loadbalancers'],
            protocol=constants.PROTOCOL_HTTP,
            lb_algorithm=constants.LB_ALGORITHM_ROUND_ROBIN,
            **self._common())
        self.repos.health_monitor.create(
            self.session, id=self.ids['healthmonitors'],
            pool_id=self.ids['pools'], type=constants.HEALTH_MONITOR_TCP,
            delay=1, timeout=1, fall_threshold=1, rise_threshold=1,
            **self._common())
        self._member(self.ids['members'], 80)
        self._l7policy(self.ids['l7policies'], self.ids['l7rules'], 1)
        self.session.commit()

        publish = mock.patch.object(driver_updater.event_relay, 'publish')
        self.publish = publish.start()
        self.addCleanup(publish.stop)
        self.queries = []
        sa.event.listen(sa.engine.Engine, 'before_cursor_execute',
                        self._count)
        self.addCleanup(sa.event.remove, sa.engine.Engine,
                        'before_cursor_execute', self._count)

    def _count(self, *args):
        self.queries.append(args[2])

    def _common(self):
        return {'project_id': self.project_id, 'enabled': True,
                'provisioning_status': constants.PENDING_UPDATE,
                'operating_status': constants.ONLINE}

    def _member(self, member_id, port):
        self.repos.member.create(
            self.session, id=member_id, pool_id=self.ids['pools'],
            ip_address='192.0.2.1', protocol_port=port, backup=False,
            **self._common())

    def _l7policy(self, l7policy_id, l7rule_id, position):
        self.repos.l7policy.create(
            self.session, id=l7policy_id, listener_id=self.ids['listeners'],
            action=constants.L7POLICY_ACTION_REJECT, position=position,
            **self._common())
        self.repos.l7rule.create(
            self.session, id=l7rule_id, l7policy_id=l7policy_id,
            type=constants.L7RULE_TYPE_PATH, value='/%d' % position,
            compare_type=constants.L7RULE_COMPARE_TYPE_STARTS_WITH,
            **self._common())

    def _report(self):
        """Report every first object ACTIVE: the queries and the events."""
        self.session.commit()
        del self.queries[:]
        self.publish.reset_mock()
        result = driver_updater.DriverUpdater().update_loadbalancer_status({
            name: [{'id': object_id,
                    'provisioning_status': constants.ACTIVE}]
            for name, object_id in self.ids.items()})
        self.assertEqual({'status_code': 200}, result)
        return len(self.queries), {
            call[0][1]: call[0][2] for call in self.publish.call_args_list}

    def test_each_object_is_announced_with_its_load_balancer(self):
        _, events = self._report()
        self.assertEqual(
            {'octavia.%s.update.end' % name for name in (
                'loadbalancer', 'listener', 'pool', 'member',
                'healthmonitor', 'l7policy', 'l7rule')}, set(events))
        for event_type, payload in events.items():
            self.assertEqual(self.ids['loadbalancers'],
                             payload['loadbalancer_id'], event_type)
            self.assertEqual(self.project_id, payload['project_id'])
            self.assertEqual(constants.ACTIVE, payload['provisioning_status'])
        lb = events['octavia.loadbalancer.update.end']
        self.assertEqual(('incus', '192.0.2.10', 'vip-port'), (
            lb['provider'], lb['vip_address'], lb['vip_port_id']))
        self.assertEqual(self.ids['pools'], events[
            'octavia.member.update.end']['pool_id'])
        self.assertEqual(self.ids['pools'], events[
            'octavia.healthmonitor.update.end']['pool_id'])
        self.assertEqual(self.ids['listeners'], events[
            'octavia.l7policy.update.end']['listener_id'])
        self.assertEqual(self.ids['l7policies'], events[
            'octavia.l7rule.update.end']['l7policy_id'])

    def test_an_unknown_l7policy_is_refused(self):
        result = driver_updater.DriverUpdater().update_loadbalancer_status({
            'l7policies': [{'id': uuidutils.generate_uuid(),
                            'operating_status': constants.ONLINE}]})
        self.assertEqual(500, result['status_code'])
        self.assertEqual('l7policies', result['status_object'])

    def test_a_report_costs_the_same_on_a_large_load_balancer(self):
        small, _ = self._report()
        for i in range(2, 12):
            self._member(uuidutils.generate_uuid(), 80 + i)
            self._l7policy(uuidutils.generate_uuid(),
                           uuidutils.generate_uuid(), i)
        self.session.commit()
        for model in (models.LoadBalancer, models.Listener, models.Pool,
                      models.Member, models.HealthMonitor, models.L7Policy,
                      models.L7Rule):
            self.session.query(model).update(
                {'provisioning_status': constants.PENDING_UPDATE})
        large, events = self._report()
        self.assertEqual(7, len(events))
        self.assertEqual(small, large)
