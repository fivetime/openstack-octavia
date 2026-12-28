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
from taskflow import engines

from octavia.api.drivers.driver_agent import driver_updater
from octavia.common import constants
from octavia.controller.worker.v2.flows import l7policy_flows
from octavia.controller.worker.v2.flows import listener_flows
from octavia.controller.worker.v2.flows import load_balancer_flows
from octavia.db import models
from octavia.db import repositories
from octavia.tests.functional.db import base


class TestQuotaOfCascadeDeletes(base.OctaviaDBTestBase):
    """Rows the database deletes with their parent leave the quota as well."""

    def setUp(self):
        super().setUp()
        self.conf = self.useFixture(oslo_fixture.Config(cfg.CONF))
        self.conf.config(group='api_settings',
                         auth_strategy=constants.TESTING)
        self.conf.config(group='controller_worker',
                         amphora_driver='amphora_noop_driver',
                         compute_driver='compute_noop_driver',
                         network_driver='network_noop_driver')
        self.repos = repositories.Repositories()
        self.project_id = uuidutils.generate_uuid()
        common = {'project_id': self.project_id, 'enabled': True,
                  'provisioning_status': constants.ACTIVE,
                  'operating_status': constants.ONLINE}
        self.lb_id, self.listener_id, self.pool_id = (
            uuidutils.generate_uuid() for i in range(3))
        self.repos.load_balancer.create(self.session, id=self.lb_id, **common)
        self.repos.vip.create(self.session, load_balancer_id=self.lb_id,
                              ip_address='192.0.2.10')
        self.repos.listener.create(
            self.session, id=self.listener_id, protocol_port=80,
            protocol=constants.PROTOCOL_HTTP, connection_limit=1,
            load_balancer_id=self.lb_id, **common)
        self.repos.pool.create(
            self.session, id=self.pool_id, load_balancer_id=self.lb_id,
            protocol=constants.PROTOCOL_HTTP,
            lb_algorithm=constants.LB_ALGORITHM_ROUND_ROBIN, **common)
        self.repos.health_monitor.create(
            self.session, id=uuidutils.generate_uuid(), pool_id=self.pool_id,
            type=constants.HEALTH_MONITOR_TCP, delay=1, timeout=1,
            fall_threshold=1, rise_threshold=1, **common)
        self.member_ids = [uuidutils.generate_uuid() for i in range(2)]
        for port, member_id in enumerate(self.member_ids, 80):
            self.repos.member.create(
                self.session, id=member_id, pool_id=self.pool_id,
                ip_address='192.0.2.1', protocol_port=port, backup=False,
                **common)
        self.l7policy_ids = [uuidutils.generate_uuid() for i in range(2)]
        for position, l7policy_id in enumerate(self.l7policy_ids, 1):
            self.repos.l7policy.create(
                self.session, id=l7policy_id, listener_id=self.listener_id,
                action=constants.L7POLICY_ACTION_REJECT, position=position,
                **common)
            for i in range(position):
                self.repos.l7rule.create(
                    self.session, id=uuidutils.generate_uuid(),
                    l7policy_id=l7policy_id, value='/%d' % i,
                    type=constants.L7RULE_TYPE_PATH,
                    compare_type=constants.L7RULE_COMPARE_TYPE_STARTS_WITH,
                    **common)
        self.session.commit()
        # One more of each in use, so that nothing is hidden at zero
        self.repos.quotas.update(self.session, self.project_id, quota={
            'in_use_' + name: count + 1
            for name, count in self._rows().items()})
        self.session.commit()

    def _rows(self):
        self.session.expire_all()
        return {name: self.session.query(model).count() for name, model in (
            ('listener', models.Listener), ('pool', models.Pool),
            ('health_monitor', models.HealthMonitor),
            ('member', models.Member), ('l7policy', models.L7Policy),
            ('l7rule', models.L7Rule))}

    def _assert_in_use(self, **deleted):
        rows = self._rows()
        self.assertEqual(
            dict({'listener': 1, 'pool': 1, 'health_monitor': 1, 'member': 2,
                  'l7policy': 2, 'l7rule': 3}, **deleted), rows)
        quotas = self.repos.quotas.get(self.session,
                                       project_id=self.project_id)
        self.assertEqual(
            rows, {name: getattr(quotas, 'in_use_' + name) - 1
                   for name in rows})
        self.session.commit()

    def _report(self, **status):
        result = driver_updater.DriverUpdater().update_loadbalancer_status({
            name: [{'id': i, 'provisioning_status': constants.DELETED}
                   for i in ids] for name, ids in status.items()})
        self.assertEqual({'status_code': 200}, result)

    def test_driver_reports_pool(self):
        self._report(pools=[self.pool_id])
        self._assert_in_use(pool=0, health_monitor=0, member=0)

    def test_driver_reports_pool_and_a_member(self):
        self._report(pools=[self.pool_id], members=self.member_ids[:1])
        self._assert_in_use(pool=0, health_monitor=0, member=0)

    def test_driver_reports_members_after_their_pool(self):
        self._report(pools=[self.pool_id])
        self._report(members=self.member_ids)
        self._assert_in_use(pool=0, health_monitor=0, member=0)

    def test_driver_reports_listener(self):
        self._report(listeners=[self.listener_id])
        self._assert_in_use(listener=0, l7policy=0, l7rule=0)

    def test_driver_reports_l7policy(self):
        self._report(l7policies=self.l7policy_ids[1:])
        self._assert_in_use(l7policy=1, l7rule=1)

    def test_driver_reports_pool_deleted_before(self):
        self.repos.pool.update(self.session, self.pool_id,
                               provisioning_status=constants.DELETED)
        self.session.commit()
        self._report(pools=[self.pool_id])
        quotas = self.repos.quotas.get(self.session,
                                       project_id=self.project_id)
        self.assertEqual((2, 2, 3), (
            quotas.in_use_pool, quotas.in_use_health_monitor,
            quotas.in_use_member))

    def test_driver_reports_pool_with_too_few_in_use(self):
        self.repos.quotas.update(self.session, self.project_id,
                                 quota={'in_use_member': 1})
        self.session.commit()
        self._report(pools=[self.pool_id])
        self.assertEqual(0, self.repos.quotas.get(
            self.session, project_id=self.project_id).in_use_member)

    def _run(self, flow, **store):
        engines.run(flow, store=dict(store, **{
            constants.PROJECT_ID: self.project_id,
            constants.LOADBALANCER_ID: self.lb_id}))

    def test_amphora_cascade_delete_of_listener(self):
        listener = {constants.LISTENER_ID: self.listener_id}
        self._run(listener_flows.ListenerFlows()
                  .get_delete_listener_internal_flow(listener))
        self._assert_in_use(listener=0, l7policy=0, l7rule=0)

    def test_amphora_cascade_delete_of_several_listeners(self):
        listener_ids = [uuidutils.generate_uuid() for i in range(2)]
        for port, listener_id in enumerate(listener_ids, 81):
            self.repos.listener.create(
                self.session, id=listener_id, protocol_port=port,
                protocol=constants.PROTOCOL_HTTP, connection_limit=1,
                load_balancer_id=self.lb_id, project_id=self.project_id,
                enabled=True, provisioning_status=constants.ACTIVE,
                operating_status=constants.ONLINE)
        self.repos.quotas.update(self.session, self.project_id,
                                 quota={'in_use_listener': 4})
        self.session.commit()
        listener_ids.insert(1, self.listener_id)
        self._run(load_balancer_flows.LoadBalancerFlows()
                  ._get_delete_listeners_flow([
                      {constants.LISTENER_ID: listener_id}
                      for listener_id in listener_ids]))
        self._assert_in_use(listener=0, l7policy=0, l7rule=0)

    def test_amphora_delete_listener(self):
        listener = {constants.LISTENER_ID: self.listener_id,
                    constants.LOADBALANCER_ID: self.lb_id}
        self._run(listener_flows.ListenerFlows().get_delete_listener_flow(),
                  listener=listener)
        self._assert_in_use(listener=0, l7policy=0, l7rule=0)

    def test_amphora_delete_l7policy(self):
        self._run(l7policy_flows.L7PolicyFlows().get_delete_l7policy_flow(),
                  l7policy={constants.L7POLICY_ID: self.l7policy_ids[1],
                            constants.PROJECT_ID: self.project_id},
                  listeners=[{constants.LISTENER_ID: self.listener_id}])
        self._assert_in_use(l7policy=1, l7rule=1)

    def test_amphora_delete_listener_reverted(self):
        listener = {constants.LISTENER_ID: self.listener_id,
                    constants.LOADBALANCER_ID: self.lb_id}
        flow = listener_flows.ListenerFlows().get_delete_listener_flow()
        with mock.patch('octavia.controller.worker.v2.tasks.database_tasks.'
                        'MarkLBActiveInDBByListener.execute',
                        side_effect=RuntimeError):
            self.assertRaises(RuntimeError, self._run, flow,
                              listener=listener)
        quotas = self.repos.quotas.get(self.session,
                                       project_id=self.project_id)
        self.assertEqual((2, 3, 4), (
            quotas.in_use_listener, quotas.in_use_l7policy,
            quotas.in_use_l7rule))
