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
import copy
from unittest import mock
from unittest.mock import call

from octavia_lib.api.drivers import exceptions as driver_exceptions
from octavia_lib.common import constants as lib_consts
from oslo_config import cfg
from oslo_config import fixture as oslo_fixture
from oslo_utils import uuidutils
from sqlalchemy.orm import exc as sa_exception

from octavia.api.drivers.driver_agent import driver_updater
from octavia.common import constants
from octavia.common import data_models
from octavia.common import exceptions
import octavia.tests.unit.base as base


class TestDriverUpdater(base.TestCase):

    @mock.patch('octavia.db.repositories.LoadBalancerRepository')
    @mock.patch('octavia.db.repositories.ListenerRepository')
    @mock.patch('octavia.db.repositories.L7PolicyRepository')
    @mock.patch('octavia.db.repositories.L7RuleRepository')
    @mock.patch('octavia.db.repositories.PoolRepository')
    @mock.patch('octavia.db.repositories.HealthMonitorRepository')
    @mock.patch('octavia.db.repositories.MemberRepository')
    @mock.patch('octavia.db.api.get_session')
    def setUp(self, mock_get_session, mock_member_repo, mock_health_repo,
              mock_pool_repo, mock_l7r_repo, mock_l7p_repo, mock_list_repo,
              mock_lb_repo):
        super().setUp()
        self.mock_session = mock.MagicMock()
        mock_get_session.return_value = self.mock_session

        member_mock = mock.MagicMock()
        mock_member_repo.return_value = member_mock
        self.mock_member_repo = member_mock
        health_mock = mock.MagicMock()
        mock_health_repo.return_value = health_mock
        self.mock_health_repo = health_mock
        pool_mock = mock.MagicMock()
        mock_pool_repo.return_value = pool_mock
        self.mock_pool_repo = pool_mock
        l7r_mock = mock.MagicMock()
        mock_l7r_repo.return_value = l7r_mock
        self.mock_l7r_repo = l7r_mock
        l7p_mock = mock.MagicMock()
        mock_l7p_repo.return_value = l7p_mock
        self.mock_l7p_repo = l7p_mock
        list_mock = mock.MagicMock()
        mock_list_repo.return_value = list_mock
        self.mock_list_repo = list_mock
        lb_mock = mock.MagicMock()
        mock_lb_repo.return_value = lb_mock
        self.mock_lb_repo = lb_mock
        self.driver_updater = driver_updater.DriverUpdater()
        self.ref_ok_response = {lib_consts.STATUS_CODE:
                                lib_consts.DRVR_STATUS_CODE_OK}
        mock_lb = mock.MagicMock()
        self.lb_id = uuidutils.generate_uuid()
        self.lb_project_id = uuidutils.generate_uuid()
        mock_lb.id = self.lb_id
        mock_lb.project_id = self.lb_project_id
        mock_lb.provisioning_status = lib_consts.ACTIVE
        self.lb_data_model = 'FakeLBDataModel'
        self.mock_lb_repo.model_class.__data_model__ = self.lb_data_model
        self.mock_lb_repo.get.return_value = mock_lb
        self.mock_row = self.mock_session.query.return_value.filter_by
        self.mock_row.return_value.first.return_value = mock_lb
        publish = mock.patch.object(driver_updater.event_relay, 'publish')
        self.publish = publish.start()
        self.addCleanup(publish.stop)
        self.conf = self.useFixture(oslo_fixture.Config(cfg.CONF))

    @mock.patch('octavia.common.utils.get_network_driver')
    def test_check_for_lb_vip_deallocate(self, mock_get_net_drvr):
        mock_repo = mock.MagicMock()
        mock_lb = mock.MagicMock()
        mock_vip = mock.MagicMock()
        mock_octavia_owned = mock.PropertyMock(side_effect=[True, False])
        type(mock_vip).octavia_owned = mock_octavia_owned
        mock_lb.vip = mock_vip
        mock_repo.get.return_value = mock_lb
        mock_net_drvr = mock.MagicMock()
        mock_get_net_drvr.return_value = mock_net_drvr

        self.driver_updater._check_for_lb_vip_deallocate(mock_repo, 'bogus_id')
        mock_net_drvr.deallocate_vip.assert_called_once_with(mock_vip)

        mock_net_drvr.reset_mock()
        self.driver_updater._check_for_lb_vip_deallocate(mock_repo, 'bogus_id')
        mock_net_drvr.deallocate_vip.assert_not_called()

        # A VIP Octavia does not own never loads the load balancer.
        mock_repo.reset_mock()
        scalar = self.mock_session.query.return_value.filter_by.return_value
        scalar.scalar.return_value = False
        self.driver_updater._check_for_lb_vip_deallocate(mock_repo, 'bogus_id')
        mock_repo.get.assert_not_called()
        mock_net_drvr.deallocate_vip.assert_not_called()

    @mock.patch('octavia.db.repositories.Repositories.decrement_quota')
    @mock.patch('octavia.db.api.get_session')
    def test_decrement_quota(self, mock_get_session, mock_dec_quota):
        mock_dec_quota.side_effect = [mock.DEFAULT,
                                      exceptions.OctaviaException('Boom')]

        self.driver_updater._decrement_quota(self.mock_lb_repo,
                                             'FakeName', self.lb_id)
        mock_dec_quota.assert_called_once_with(
            self.mock_session, self.mock_lb_repo.model_class.__data_model__,
            self.lb_project_id)
        self.mock_session.commit.assert_called_once()
        self.mock_session.rollback.assert_not_called()
        # Only the two columns are read, never the whole object.
        self.mock_session.query.assert_called_once_with(
            self.mock_lb_repo.model_class.provisioning_status,
            self.mock_lb_repo.model_class.project_id)
        self.mock_row.assert_called_once_with(id=self.lb_id)
        self.mock_lb_repo.get.assert_not_called()

        # Test exception path
        mock_dec_quota.reset_mock()
        self.mock_session.reset_mock()
        self.assertRaises(exceptions.OctaviaException,
                          self.driver_updater._decrement_quota,
                          self.mock_lb_repo, 'FakeName', self.lb_id)
        mock_dec_quota.assert_called_once_with(
            self.mock_session, self.mock_lb_repo.model_class.__data_model__,
            self.lb_project_id)
        self.mock_session.commit.assert_not_called()
        self.mock_session.rollback.assert_called_once()

        # Test already deleted path
        mock_dec_quota.reset_mock()
        self.mock_session.reset_mock()
        # Create a local mock LB and LB_repo for this test
        mock_lb = mock.MagicMock()
        mock_lb.id = self.lb_id
        mock_lb.provisioning_status = lib_consts.DELETED
        mock_lb_repo = mock.MagicMock()
        mock_lb_repo.model_class.__data_model__ = self.lb_data_model
        self.mock_row.return_value.first.return_value = mock_lb
        self.driver_updater._decrement_quota(mock_lb_repo,
                                             'FakeName', self.lb_id)
        mock_dec_quota.assert_not_called()
        self.mock_session.commit.assert_not_called()
        self.mock_session.rollback.assert_called_once()

        # Test not found path
        self.mock_session.reset_mock()
        self.mock_row.return_value.first.return_value = None
        self.assertRaises(driver_exceptions.NotFound,
                          self.driver_updater._decrement_quota,
                          mock_lb_repo, 'FakeName', self.lb_id)
        self.mock_session.rollback.assert_called_once()

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater._decrement_quota')
    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater._check_for_lb_vip_deallocate')
    def test_process_status_update(self, mock_deallocate,
                                   mock_decrement_quota):
        mock_repo = mock.MagicMock()
        list_dict = {"id": 2,
                     lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                     lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        list_prov_dict = {"id": 2,
                          lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE}
        list_oper_dict = {"id": 2,
                          lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        list_deleted_dict = {
            "id": 2, lib_consts.PROVISIONING_STATUS: lib_consts.DELETED,
            lib_consts.OPERATING_STATUS: lib_consts.ONLINE}

        # Test with full record
        self.driver_updater._process_status_update(mock_repo, 'FakeName',
                                                   list_dict)
        mock_repo.update.assert_called_once_with(
            self.mock_session, 2, provisioning_status=lib_consts.ACTIVE,
            operating_status=lib_consts.ONLINE)
        mock_repo.delete.assert_not_called()

        # Test with only provisioning status record
        mock_repo.reset_mock()
        self.driver_updater._process_status_update(mock_repo, 'FakeName',
                                                   list_prov_dict)
        mock_repo.update.assert_called_once_with(
            self.mock_session, 2, provisioning_status=lib_consts.ACTIVE)
        mock_repo.delete.assert_not_called()

        # Test with only operating status record
        mock_repo.reset_mock()
        self.driver_updater._process_status_update(mock_repo, 'FakeName',
                                                   list_oper_dict)
        mock_repo.update.assert_called_once_with(
            self.mock_session, 2, operating_status=lib_consts.ONLINE)
        mock_repo.delete.assert_not_called()

        # Test with deleted but delete_record False
        mock_repo.reset_mock()
        self.driver_updater._process_status_update(mock_repo, 'FakeName',
                                                   list_deleted_dict)
        mock_repo.update.assert_called_once_with(
            self.mock_session, 2, provisioning_status=lib_consts.DELETED,
            operating_status=lib_consts.ONLINE)
        mock_repo.delete.assert_not_called()
        mock_decrement_quota.assert_called_once_with(mock_repo, 'FakeName', 2)

        # Test with an empty update
        mock_repo.reset_mock()
        self.driver_updater._process_status_update(mock_repo, 'FakeName',
                                                   {"id": 2})
        mock_repo.update.assert_not_called()
        mock_repo.delete.assert_not_called()

        # Test with deleted and delete_record True
        mock_decrement_quota.reset_mock()
        mock_repo.reset_mock()
        self.driver_updater._process_status_update(
            mock_repo, 'FakeName', list_deleted_dict, delete_record=True)
        mock_repo.delete.assert_called_once_with(self.mock_session, id=2)
        mock_repo.update.assert_not_called()
        mock_decrement_quota.assert_called_once_with(mock_repo, 'FakeName', 2)

        # Test with LB Delete
        mock_decrement_quota.reset_mock()
        mock_repo.reset_mock()
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.LOADBALANCERS, list_deleted_dict)
        mock_deallocate.assert_called_once_with(mock_repo, 2)
        mock_decrement_quota.assert_called_once_with(
            mock_repo, lib_consts.LOADBALANCERS, 2)

        # Test with an exception
        mock_repo.reset_mock()
        mock_repo.update.side_effect = Exception('boom')
        self.assertRaises(driver_exceptions.UpdateStatusError,
                          self.driver_updater._process_status_update,
                          mock_repo, 'FakeName', list_dict)

        # Test with no ID record
        mock_repo.reset_mock()
        self.assertRaises(driver_exceptions.UpdateStatusError,
                          self.driver_updater._process_status_update,
                          mock_repo, 'FakeName', {"fake": "data"})

    def _resize(self, record=None, **lb_attrs):
        conf = self.useFixture(oslo_fixture.Config(cfg.CONF))
        conf.config(group='controller_worker',
                    loadbalancer_topology=constants.TOPOLOGY_SINGLE)
        lb = self.mock_lb_repo.get.return_value
        lb.provisioning_status = lib_consts.PENDING_UPDATE
        lb.provider = 'incus'
        lb.topology = constants.TOPOLOGY_SINGLE
        lb.flavor_id = 'old'
        for name, value in lb_attrs.items():
            setattr(lb, name, value)
        self.driver_updater.repos = mock.MagicMock()
        flavors = self.driver_updater.repos.flavor
        flavors.get_flavor_provider.return_value = 'incus'
        flavors.get_flavor_metadata_dict.return_value = {}
        if record is None:
            record = {lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                      constants.FLAVOR_ID: 'new'}
        record = dict(record, id=self.lb_id)
        self.mock_lb_repo.update.reset_mock()
        return flavors, lambda: self.driver_updater._process_status_update(
            self.mock_lb_repo, lib_consts.LOADBALANCERS, record)

    def _assert_written(self, **kwargs):
        self.mock_lb_repo.update.assert_called_once_with(
            self.mock_session, self.lb_id, **kwargs)

    def test_a_completed_resize_writes_the_flavor(self):
        _, report = self._resize()
        report()
        self._assert_written(provisioning_status=lib_consts.ACTIVE,
                             flavor_id='new')

    def test_a_failed_resize_keeps_the_flavor(self):
        _, report = self._resize(
            {lib_consts.PROVISIONING_STATUS: lib_consts.ERROR,
             constants.FLAVOR_ID: 'new'})
        report()
        self._assert_written(provisioning_status=lib_consts.ERROR)

    def test_a_flavor_without_a_status_is_ignored(self):
        _, report = self._resize({constants.FLAVOR_ID: 'new'})
        report()
        self.mock_lb_repo.update.assert_not_called()

    def test_a_flavor_outside_an_update_is_ignored(self):
        _, report = self._resize(provisioning_status=lib_consts.ACTIVE)
        report()
        self._assert_written(provisioning_status=lib_consts.ACTIVE)

    def test_an_unknown_flavor_is_ignored(self):
        flavors, report = self._resize()
        flavors.get_flavor_provider.side_effect = sa_exception.NoResultFound
        report()
        self._assert_written(provisioning_status=lib_consts.ACTIVE)

    def test_a_flavor_of_another_provider_is_ignored(self):
        flavors, report = self._resize()
        flavors.get_flavor_provider.return_value = 'amphora'
        report()
        self._assert_written(provisioning_status=lib_consts.ACTIVE)

    def test_a_flavor_of_another_topology_is_ignored(self):
        flavors, report = self._resize()
        flavors.get_flavor_metadata_dict.return_value = {
            constants.LOADBALANCER_TOPOLOGY: constants.TOPOLOGY_ACTIVE_STANDBY}
        report()
        self._assert_written(provisioning_status=lib_consts.ACTIVE)

    def test_the_topology_defaults_to_the_configured_one(self):
        _, report = self._resize(
            topology=constants.TOPOLOGY_ACTIVE_STANDBY)
        report()
        self._assert_written(provisioning_status=lib_consts.ACTIVE)

    def test_the_current_flavor_is_not_rewritten(self):
        _, report = self._resize(flavor_id='new')
        with mock.patch.object(driver_updater.LOG, 'warning') as warning:
            report()
        warning.assert_not_called()
        self._assert_written(provisioning_status=lib_consts.ACTIVE)

    def test_only_load_balancers_take_a_flavor(self):
        mock_repo = mock.MagicMock()
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.LISTENERS,
            {'id': 2, lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
             constants.FLAVOR_ID: 'new'})
        mock_repo.update.assert_called_once_with(
            self.mock_session, 2, provisioning_status=lib_consts.ACTIVE)

    def test_event_types(self):
        cases = [
            (lib_consts.PENDING_CREATE, lib_consts.ACTIVE,
             'octavia.member.create.end'),
            (lib_consts.PENDING_UPDATE, lib_consts.ACTIVE,
             'octavia.member.update.end'),
            (lib_consts.PENDING_DELETE, lib_consts.DELETED,
             'octavia.member.delete.end'),
            (lib_consts.ACTIVE, lib_consts.DELETED,
             'octavia.member.delete.end'),
            (lib_consts.PENDING_CREATE, lib_consts.ERROR,
             'octavia.member.create.error'),
            (lib_consts.ACTIVE, lib_consts.ACTIVE, None),
            (lib_consts.ERROR, lib_consts.ACTIVE, None),
            (lib_consts.DELETED, lib_consts.DELETED, None),
            (None, lib_consts.ACTIVE, None),
        ]
        for prev, new, expected in cases:
            self.assertEqual(expected, driver_updater._event_type(
                lib_consts.MEMBERS, prev, new), (prev, new))

    def _member(self, prev_status):
        query = self.mock_session.query.return_value.filter_by.return_value
        query.scalar.return_value = prev_status
        query.update.return_value = 1
        member = data_models.Member(
            id='m1', project_id='p1', pool_id='pool1',
            ip_address='10.0.0.5', protocol_port=80, weight=1,
            enabled=True, provisioning_status=prev_status,
            operating_status=lib_consts.OFFLINE)
        self.mock_read = self.mock_session.query.return_value.options
        self.mock_read.return_value.filter_by.return_value.first = (
            mock.Mock(return_value=member))
        parent = mock.patch.object(driver_updater, '_parent_lb_id',
                                   return_value='lb1')
        parent.start()
        self.addCleanup(parent.stop)
        return mock.MagicMock()

    def _sent(self):
        self.publish.assert_called_once()
        _, event_type, payload = self.publish.call_args[0]
        return event_type, payload

    def test_a_completed_create_is_announced(self):
        mock_repo = self._member(lib_consts.PENDING_CREATE)
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.MEMBERS,
            {'id': 'm1', lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
             lib_consts.OPERATING_STATUS: lib_consts.ONLINE})
        event_type, payload = self._sent()
        self.assertEqual('octavia.member.create.end', event_type)
        self.assertEqual('m1', payload['member_id'])
        self.assertEqual('lb1', payload['loadbalancer_id'])
        self.assertEqual('pool1', payload['pool_id'])
        self.assertEqual('p1', payload['project_id'])
        self.assertEqual(lib_consts.ACTIVE, payload['provisioning_status'])
        self.assertEqual(lib_consts.ONLINE, payload['operating_status'])

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater._decrement_quota')
    def test_a_delete_is_announced_from_the_row_read_before_it(
            self, mock_decrement_quota):
        mock_repo = self._member(lib_consts.PENDING_DELETE)
        mock_repo.delete.side_effect = lambda *a, **k: (
            self.mock_read.assert_called_once())
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.MEMBERS,
            {'id': 'm1', lib_consts.PROVISIONING_STATUS: lib_consts.DELETED},
            delete_record=True)
        mock_repo.delete.assert_called_once()
        event_type, payload = self._sent()
        self.assertEqual('octavia.member.delete.end', event_type)
        self.assertEqual(lib_consts.DELETED, payload['provisioning_status'])

    def test_a_transition_another_report_already_made_is_silent(self):
        mock_repo = self._member(lib_consts.PENDING_CREATE)
        query = self.mock_session.query.return_value.filter_by.return_value
        query.update.return_value = 0
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.MEMBERS,
            {'id': 'm1', lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE})
        self.publish.assert_not_called()
        mock_repo.update.assert_called_once()

    def test_a_report_without_a_transition_is_silent(self):
        mock_repo = self._member(lib_consts.ACTIVE)
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.MEMBERS,
            {'id': 'm1', lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE})
        self.publish.assert_not_called()
        self.mock_read.assert_not_called()

    def test_a_failed_send_does_not_fail_the_update(self):
        mock_repo = self._member(lib_consts.PENDING_CREATE)
        self.publish.side_effect = Exception('bus down')
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.MEMBERS,
            {'id': 'm1', lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE})
        mock_repo.update.assert_called_once()

    def test_events_can_be_disabled(self):
        self.conf.config(group='controller_worker', event_notifications=False)
        mock_repo = self._member(lib_consts.PENDING_CREATE)
        self.driver_updater._process_status_update(
            mock_repo, lib_consts.MEMBERS,
            {'id': 'm1', lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE})
        self.publish.assert_not_called()
        mock_repo.update.assert_called_once()

    @mock.patch('octavia.api.drivers.driver_agent.driver_updater.'
                'DriverUpdater._process_status_update')
    def test_update_loadbalancer_status(self, mock_status_update):
        mock_status_update.side_effect = [
            mock.DEFAULT, mock.DEFAULT, mock.DEFAULT, mock.DEFAULT,
            mock.DEFAULT, mock.DEFAULT, mock.DEFAULT,
            driver_exceptions.UpdateStatusError(
                fault_string='boom', status_object='fruit',
                status_object_id='1', status_record='grape'),
            Exception('boom')]
        lb_dict = {"id": 1, lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                   lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        list_dict = {"id": 2,
                     lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                     lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        pool_dict = {"id": 3,
                     lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                     lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        member_dict = {"id": 4,
                       lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                       lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        hm_dict = {"id": 5, lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                   lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        l7p_dict = {"id": 6, lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                    lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        l7r_dict = {"id": 7, lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE,
                    lib_consts.OPERATING_STATUS: lib_consts.ONLINE}
        status_dict = {lib_consts.LOADBALANCERS: [lb_dict],
                       lib_consts.LISTENERS: [list_dict],
                       lib_consts.POOLS: [pool_dict],
                       lib_consts.MEMBERS: [member_dict],
                       lib_consts.HEALTHMONITORS: [hm_dict],
                       lib_consts.L7POLICIES: [l7p_dict],
                       lib_consts.L7RULES: [l7r_dict]}

        result = self.driver_updater.update_loadbalancer_status(
            copy.deepcopy(status_dict))

        calls = [call(self.mock_member_repo, lib_consts.MEMBERS, member_dict,
                      delete_record=True),
                 call(self.mock_health_repo, lib_consts.HEALTHMONITORS,
                      hm_dict, delete_record=True),
                 call(self.mock_pool_repo, lib_consts.POOLS, pool_dict,
                      delete_record=True),
                 call(self.mock_l7r_repo, lib_consts.L7RULES, l7r_dict,
                      delete_record=True),
                 call(self.mock_l7p_repo, lib_consts.L7POLICIES, l7p_dict,
                      delete_record=True),
                 call(self.mock_list_repo, lib_consts.LISTENERS, list_dict,
                      delete_record=True),
                 call(self.mock_lb_repo, lib_consts.LOADBALANCERS,
                      lb_dict)]
        mock_status_update.assert_has_calls(calls)
        self.assertEqual(self.ref_ok_response, result)

        # Test empty status updates
        mock_status_update.reset_mock()
        result = self.driver_updater.update_loadbalancer_status({})
        mock_status_update.assert_not_called()
        self.assertEqual(self.ref_ok_response, result)

        # Test UpdateStatusError case
        ref_update_status_error = {
            lib_consts.FAULT_STRING: 'boom',
            lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
            lib_consts.STATUS_OBJECT: 'fruit',
            lib_consts.STATUS_OBJECT_ID: '1'}
        result = self.driver_updater.update_loadbalancer_status(
            copy.deepcopy(status_dict))
        self.assertEqual(ref_update_status_error, result)

        # Test general exceptions
        result = self.driver_updater.update_loadbalancer_status(
            copy.deepcopy(status_dict))
        self.assertEqual({
            lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
            lib_consts.FAULT_STRING: 'boom'}, result)

    @mock.patch('time.time')
    @mock.patch('octavia.statistics.stats_base.update_stats_via_driver')
    def test_update_listener_statistics(self, mock_stats_base, mock_time):
        mock_time.return_value = 12345.6
        listener_stats_li = [
            {"id": 1,
             "active_connections": 10,
             "bytes_in": 20,
             "bytes_out": 30,
             "request_errors": 40,
             "total_connections": 50},
            {"id": 2,
             "active_connections": 60,
             "bytes_in": 70,
             "bytes_out": 80,
             "request_errors": 90,
             "total_connections": 100}]
        listener_stats_dict = {"listeners": listener_stats_li}

        mock_stats_base.side_effect = [mock.DEFAULT, Exception('boom')]
        result = self.driver_updater.update_listener_statistics(
            listener_stats_dict)
        listener_stats_objects = [
            data_models.ListenerStatistics(
                listener_id=listener_stats_li[0]['id'],
                active_connections=listener_stats_li[0]['active_connections'],
                bytes_in=listener_stats_li[0]['bytes_in'],
                bytes_out=listener_stats_li[0]['bytes_out'],
                request_errors=listener_stats_li[0]['request_errors'],
                total_connections=listener_stats_li[0]['total_connections'],
                received_time=mock_time.return_value),
            data_models.ListenerStatistics(
                listener_id=listener_stats_li[1]['id'],
                active_connections=listener_stats_li[1]['active_connections'],
                bytes_in=listener_stats_li[1]['bytes_in'],
                bytes_out=listener_stats_li[1]['bytes_out'],
                request_errors=listener_stats_li[1]['request_errors'],
                total_connections=listener_stats_li[1]['total_connections'],
                received_time=mock_time.return_value)]
        mock_stats_base.assert_called_once_with(listener_stats_objects)
        self.assertEqual(self.ref_ok_response, result)

        # Test empty stats updates
        mock_stats_base.reset_mock()
        result = self.driver_updater.update_listener_statistics({})
        mock_stats_base.assert_not_called()
        self.assertEqual(self.ref_ok_response, result)

        # Test missing ID
        bad_id_dict = {"listeners": [{"notID": "one"}]}
        result = self.driver_updater.update_listener_statistics(bad_id_dict)
        ref_update_listener_stats_error = {
            lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
            lib_consts.STATS_OBJECT: lib_consts.LISTENERS,
            lib_consts.FAULT_STRING: "'id'"}
        self.assertEqual(ref_update_listener_stats_error, result)

        # Test for replace exception
        result = self.driver_updater.update_listener_statistics(
            listener_stats_dict)
        ref_update_listener_stats_error = {
            lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
            lib_consts.STATS_OBJECT: lib_consts.LISTENERS,
            lib_consts.FAULT_STRING: 'boom'}
        self.assertEqual(ref_update_listener_stats_error, result)

    def test_process_status_update_lb_deleted_is_terminal(self):
        self.mock_row.return_value.scalar.return_value = lib_consts.DELETED

        # A late ACTIVE must not resurrect a DELETED load balancer
        self.driver_updater._process_status_update(
            self.mock_lb_repo, lib_consts.LOADBALANCERS,
            {"id": self.lb_id,
             lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE})
        self.mock_lb_repo.update.assert_not_called()

        # Neither must an operating status only update
        self.driver_updater._process_status_update(
            self.mock_lb_repo, lib_consts.LOADBALANCERS,
            {"id": self.lb_id,
             lib_consts.OPERATING_STATUS: lib_consts.ONLINE})
        self.mock_lb_repo.update.assert_not_called()

        # A load balancer that is not deleted is still updated
        self.mock_row.return_value.scalar.return_value = (
            lib_consts.PENDING_UPDATE)
        self.driver_updater._process_status_update(
            self.mock_lb_repo, lib_consts.LOADBALANCERS,
            {"id": self.lb_id,
             lib_consts.PROVISIONING_STATUS: lib_consts.ACTIVE})
        self.mock_lb_repo.update.assert_called_once_with(
            self.mock_session, self.lb_id,
            provisioning_status=lib_consts.ACTIVE)
