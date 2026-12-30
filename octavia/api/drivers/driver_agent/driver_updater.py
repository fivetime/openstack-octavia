# Copyright 2018 Rackspace, US Inc.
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

import time

from octavia_lib.api.drivers import exceptions as driver_exceptions
from octavia_lib.common import constants as lib_consts
from oslo_config import cfg
from oslo_log import log as logging
from oslo_utils import excutils
from sqlalchemy import orm
from sqlalchemy.orm import exc as sa_exception

from octavia.api.drivers.driver_agent import event_relay
from octavia.common import constants as consts
from octavia.common import data_models
from octavia.common import exceptions
from octavia.common import utils
from octavia.db import api as db_apis
from octavia.db import models
from octavia.db import repositories as repo
from octavia.statistics import stats_base

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

_EVENT_OBJECTS = {
    consts.LOADBALANCERS: 'loadbalancer',
    lib_consts.LISTENERS: 'listener',
    consts.POOLS: 'pool',
    consts.MEMBERS: 'member',
    consts.HEALTHMONITORS: 'healthmonitor',
    consts.L7POLICIES: 'l7policy',
    consts.L7RULES: 'l7rule',
}
_PENDING_OPS = {
    consts.PENDING_CREATE: 'create',
    consts.PENDING_UPDATE: 'update',
    consts.PENDING_DELETE: 'delete',
}


def _event_type(object_name, prev_status, new_status):
    """Name the event a provider status report completes, if any."""
    obj = _EVENT_OBJECTS.get(object_name)
    if obj is None or prev_status is None or prev_status == new_status:
        return None
    if new_status == consts.DELETED:
        return f'octavia.{obj}.delete.end'
    op = _PENDING_OPS.get(prev_status)
    if op is None:
        return None
    if new_status == consts.ACTIVE:
        return f'octavia.{obj}.{op}.end'
    if new_status == consts.ERROR:
        return f'octavia.{obj}.{op}.error'
    return None


def _parent_lb_id(session, object_name, obj):
    """Find the load balancer an object belongs to."""
    if object_name == consts.LOADBALANCERS:
        return obj.id
    if object_name in (lib_consts.LISTENERS, consts.POOLS):
        return obj.load_balancer_id
    if object_name in (consts.MEMBERS, consts.HEALTHMONITORS):
        return session.query(models.Pool.load_balancer_id).filter_by(
            id=obj.pool_id).scalar()
    if object_name == consts.L7POLICIES:
        return session.query(models.Listener.load_balancer_id).filter_by(
            id=obj.listener_id).scalar()
    if object_name == consts.L7RULES:
        return session.query(models.Listener.load_balancer_id).join(
            models.L7Policy,
            models.L7Policy.listener_id == models.Listener.id).filter(
                models.L7Policy.id == obj.l7policy_id).scalar()
    return None


def _event_payload(object_name, obj, lb_id):
    """Render an object for its lifecycle event, without secrets."""
    name = _EVENT_OBJECTS[object_name]
    payload = {
        'id': obj.id,
        f'{name}_id': obj.id,
        'project_id': obj.project_id,
        'name': getattr(obj, 'name', None),
        'admin_state_up': obj.enabled,
        'provisioning_status': obj.provisioning_status,
        'operating_status': obj.operating_status,
        'loadbalancer_id': lb_id,
    }
    if object_name == consts.LOADBALANCERS:
        vip = obj.vip
        payload.update({
            'description': obj.description,
            'availability_zone': obj.availability_zone,
            'flavor_id': obj.flavor_id,
            'provider': obj.provider,
            'vip_address': getattr(vip, 'ip_address', None),
            'vip_network_id': getattr(vip, 'network_id', None),
            'vip_port_id': getattr(vip, 'port_id', None),
            'vip_subnet_id': getattr(vip, 'subnet_id', None),
            'vip_qos_policy_id': getattr(vip, 'qos_policy_id', None),
        })
    elif object_name == lib_consts.LISTENERS:
        payload.update({'protocol': obj.protocol,
                        'protocol_port': obj.protocol_port,
                        'default_pool_id': obj.default_pool_id})
    elif object_name == consts.POOLS:
        payload.update({'protocol': obj.protocol,
                        'lb_algorithm': obj.lb_algorithm})
    elif object_name == consts.MEMBERS:
        payload.update({'pool_id': obj.pool_id,
                        'address': obj.ip_address,
                        'protocol_port': obj.protocol_port,
                        'subnet_id': obj.subnet_id,
                        'weight': obj.weight,
                        'backup': obj.backup})
    elif object_name == consts.HEALTHMONITORS:
        payload.update({'pool_id': obj.pool_id, 'type': obj.type})
    elif object_name == consts.L7POLICIES:
        payload.update({'listener_id': obj.listener_id,
                        'action': obj.action,
                        'position': obj.position})
    elif object_name == consts.L7RULES:
        payload.update({'l7policy_id': obj.l7policy_id,
                        'type': obj.type,
                        'compare_type': obj.compare_type})
    return payload


class DriverUpdater:

    def __init__(self, **kwargs):
        self.repos = repo.Repositories()
        self.loadbalancer_repo = repo.LoadBalancerRepository()
        self.listener_repo = repo.ListenerRepository()
        self.pool_repo = repo.PoolRepository()
        self.health_mon_repo = repo.HealthMonitorRepository()
        self.member_repo = repo.MemberRepository()
        self.l7policy_repo = repo.L7PolicyRepository()
        self.l7rule_repo = repo.L7RuleRepository()
        self.listener_stats_repo = repo.ListenerStatisticsRepository()

        self.db_session = db_apis.get_session()
        super().__init__(**kwargs)

    def _check_for_lb_vip_deallocate(self, repo, lb_id):
        with self.db_session.begin():
            # Ask for the one column first: loading the load balancer also
            # loads every listener, pool and member below it.
            owned = self.db_session.query(models.Vip.octavia_owned).filter_by(
                load_balancer_id=lb_id).scalar()
            if not owned:
                return
            lb = repo.get(self.db_session, id=lb_id)
        if lb.vip.octavia_owned:
            vip = lb.vip
            # We need a backreference
            vip.load_balancer = lb
            # Only lookup the network driver if we have a VIP to deallocate
            network_driver = utils.get_network_driver()
            network_driver.deallocate_vip(vip)

    def _decrement_quota(self, repo, object_name, record_id):
        lock_session = self.db_session
        lock_session.begin()
        # Two columns are all this needs: repo.get() would load the whole
        # load balancer once for every object a cascade delete reports.
        db_object = lock_session.query(
            repo.model_class.provisioning_status,
            repo.model_class.project_id).filter_by(id=record_id).first()
        if db_object is None:
            lock_session.rollback()
            msg = ('{} with ID of {} is not present in the '
                   'database, it might have already been deleted. '
                   'Skipping quota update.'.format(
                       object_name, record_id))
            raise driver_exceptions.NotFound(msg)
        try:
            if db_object.provisioning_status == consts.DELETED:
                LOG.info('%(name)s with ID of %(id)s is already in the '
                         'DELETED state. Skipping quota update.',
                         {'name': object_name, 'id': record_id})
                lock_session.rollback()
                return
            data_model = repo.model_class.__data_model__
            self.repos.decrement_quota(lock_session, data_model,
                                       db_object.project_id)
            # Children the provider did not report are deleted by the
            # database, nothing else subtracts them.
            children = self.repos.get_cascade_children_count(
                lock_session, data_model, record_id)
            for child_model, count in children.items():
                if count:
                    self.repos.decrement_quota(
                        lock_session, child_model, db_object.project_id,
                        quantity=count)
            lock_session.commit()
        except Exception:
            with excutils.save_and_reraise_exception():
                LOG.error('Failed to decrement %(name)s quota for '
                          'project: %(proj)s the project may have excess '
                          'quota in use.', {'proj': db_object.project_id,
                                            'name': object_name})
                lock_session.rollback()

    def _flavor_change_allowed(self, lb_id, flavor_id, prov_status):
        """Whether a provider may move a load balancer to a new flavor.

        Only as the completion of a resize: the load balancer is in
        PENDING_UPDATE, the provider reports it ACTIVE and the flavor passes
        the checks the resize API applied. A failed resize keeps the old one.
        """
        lb = self.loadbalancer_repo.get(self.db_session, id=lb_id)
        if lb is None or lb.flavor_id == flavor_id:
            return False
        reason = None
        if prov_status != consts.ACTIVE:
            reason = 'the load balancer is not reported ACTIVE'
        elif lb.provisioning_status != consts.PENDING_UPDATE:
            reason = 'no update is in progress'
        else:
            try:
                provider = self.repos.flavor.get_flavor_provider(
                    self.db_session, flavor_id)
                metadata = self.repos.flavor.get_flavor_metadata_dict(
                    self.db_session, flavor_id)
            except sa_exception.NoResultFound:
                reason = 'the flavor does not exist'
            else:
                topology = metadata.get(
                    consts.LOADBALANCER_TOPOLOGY,
                    CONF.controller_worker.loadbalancer_topology)
                if provider != lb.provider:
                    reason = 'the flavor belongs to another provider'
                elif topology != lb.topology:
                    reason = 'the flavor has another topology'
        if reason:
            LOG.warning('Ignoring flavor %(flavor)s reported for load '
                        'balancer %(lb)s: %(reason)s.',
                        {'flavor': flavor_id, 'lb': lb_id, 'reason': reason})
            return False
        return True

    def _prepare_event(self, repo, object_name, record_id, prov_status):
        """Render the event this report completes before it changes rows.

        Read first because a delete removes the row the payload comes from.
        Errors are logged and swallowed: the event must not fail the update.
        """
        if (not prov_status or object_name not in _EVENT_OBJECTS or
                not CONF.controller_worker.event_notifications):
            return None
        try:
            with self.db_session.begin():
                prev_status = self.db_session.query(
                    repo.model_class.provisioning_status).filter_by(
                        id=record_id).scalar()
                event_type = _event_type(object_name, prev_status,
                                         prov_status)
                if event_type is None:
                    return None
                # The row alone: repo.get() reads the whole load balancer
                # around it, once for every object of a report.
                obj = self.db_session.query(repo.model_class).options(
                    orm.lazyload('*')).filter_by(id=record_id).first()
                lb_id = _parent_lb_id(self.db_session, object_name, obj)
                return (event_type, _event_payload(object_name, obj, lb_id),
                        prev_status)
        except Exception as e:
            LOG.warning('Could not prepare the event for %(name)s %(id)s: '
                        '%(err)s', {'name': object_name, 'id': record_id,
                                    'err': e})
            return None

    def _claim_event(self, repo, record_id, event, prov_status):
        """Keep the event only if this report is the one that moved the row.

        Two reports can read the same pending status concurrently; the
        conditional write lets exactly one of them announce the transition.
        """
        if event is None:
            return None
        try:
            claimed = self.db_session.query(repo.model_class).filter_by(
                id=record_id, provisioning_status=event[2]).update(
                    {consts.PROVISIONING_STATUS: prov_status},
                    synchronize_session=False)
        except Exception as e:
            LOG.warning('Could not claim the event for %(id)s: %(err)s',
                        {'id': record_id, 'err': e})
            return None
        return event if claimed else None

    def _write(self, repo, record_id, record_kwargs):
        if repo.model_class not in (models.L7Policy, models.L7Rule):
            repo.update(self.db_session, record_id, **record_kwargs)
            return
        # Their repositories read the whole load balancer to write a row.
        found = self.db_session.query(repo.model_class).filter_by(
            id=record_id).update(record_kwargs, synchronize_session=False)
        if not found:
            raise exceptions.NotFound(
                resource=repo.model_class.__data_model__._name(),
                id=record_id)

    @staticmethod
    def _send_event(event, record_kwargs, prov_status):
        if event is None:
            return
        event_type, payload, _ = event
        payload[consts.PROVISIONING_STATUS] = prov_status
        for key in (consts.OPERATING_STATUS, consts.FLAVOR_ID):
            if key in record_kwargs:
                payload[key] = record_kwargs[key]
        try:
            event_relay.publish({'project_id': payload['project_id']},
                                event_type, payload)
        except Exception as e:
            LOG.warning('Could not send %(event)s for %(id)s: %(err)s',
                        {'event': event_type, 'id': payload['id'], 'err': e})

    def _process_status_update(self, repo, object_name, record,
                               delete_record=False):
        # Zero it out so that if the ID is missing from a record we do not
        # report the last LB as the failed record in the exception
        record_id = None
        try:
            record_id = record['id']
            record_kwargs = {}
            prov_status = record.get(consts.PROVISIONING_STATUS, None)
            event = self._prepare_event(repo, object_name, record_id,
                                        prov_status)
            if prov_status:
                if prov_status == consts.DELETED:
                    if object_name == consts.LOADBALANCERS:
                        self._check_for_lb_vip_deallocate(repo, record_id)

                    try:
                        self._decrement_quota(repo, object_name, record_id)
                    except driver_exceptions.NotFound:
                        # prov_status is DELETED and the object no longer
                        # exists in the DB, ignore the update.
                        return

                    if delete_record and object_name != consts.LOADBALANCERS:
                        with self.db_session.begin():
                            repo.delete(self.db_session, id=record_id)
                        self._send_event(event, record_kwargs, prov_status)
                        return

                record_kwargs[consts.PROVISIONING_STATUS] = prov_status
            op_status = record.get(consts.OPERATING_STATUS, None)
            if op_status:
                record_kwargs[consts.OPERATING_STATUS] = op_status
            flavor_id = (record.get(consts.FLAVOR_ID)
                         if object_name == consts.LOADBALANCERS else None)
            if prov_status or op_status or flavor_id:
                with self.db_session.begin():
                    if (object_name == consts.LOADBALANCERS and
                            prov_status != consts.DELETED):
                        # Load balancer rows are kept in the DELETED state
                        # until housekeeping purges them, so a late or
                        # retried status update from a provider would bring
                        # a deleted load balancer back as ACTIVE, with no
                        # children and no VIP port.
                        # DELETED is terminal, never move a load balancer
                        # out of it, and do not announce such a report.
                        lb_status = self.db_session.query(
                            repo.model_class.provisioning_status).filter_by(
                                id=record_id).scalar()
                        if lb_status in (None, consts.DELETED):
                            LOG.warning('Ignoring status update %(status)s '
                                        'for load balancer %(id)s, it is '
                                        'already deleted.',
                                        {'status': record_kwargs,
                                         'id': record_id})
                            return
                    if flavor_id and self._flavor_change_allowed(
                            record_id, flavor_id, prov_status):
                        record_kwargs[consts.FLAVOR_ID] = flavor_id
                    event = self._claim_event(repo, record_id, event,
                                              prov_status)
                    if record_kwargs:
                        self._write(repo, record_id, record_kwargs)
            self._send_event(event, record_kwargs, prov_status)
        except Exception as e:
            # We need to raise a failure here to notify the driver it is
            # sending bad status data.
            raise driver_exceptions.UpdateStatusError(
                fault_string=str(e), status_object_id=record_id,
                status_object=object_name)

    def update_loadbalancer_status(self, status):
        """Update load balancer status.

        :param status: dictionary defining the provisioning status and
            operating status for load balancer objects, including pools,
            members, listeners, L7 policies, and L7 rules.
            iod (string): ID for the object.
            provisioning_status (string): Provisioning status for the object.
            operating_status (string): Operating status for the object.
            flavor_id (string): Load balancers only, optional. The flavor a
            resize moved the load balancer to, reported with the ACTIVE
            provisioning status that completes it.
        :type status: dict
        :raises: UpdateStatusError
        :returns: None
        """
        try:
            members = status.pop(consts.MEMBERS, [])
            for member in members:
                self._process_status_update(self.member_repo, consts.MEMBERS,
                                            member, delete_record=True)

            health_mons = status.pop(consts.HEALTHMONITORS, [])
            for health_mon in health_mons:
                self._process_status_update(
                    self.health_mon_repo, consts.HEALTHMONITORS, health_mon,
                    delete_record=True)

            pools = status.pop(consts.POOLS, [])
            for pool in pools:
                self._process_status_update(self.pool_repo, consts.POOLS,
                                            pool, delete_record=True)

            l7rules = status.pop(consts.L7RULES, [])
            for l7rule in l7rules:
                self._process_status_update(self.l7rule_repo, consts.L7RULES,
                                            l7rule, delete_record=True)

            l7policies = status.pop(consts.L7POLICIES, [])
            for l7policy in l7policies:
                self._process_status_update(
                    self.l7policy_repo, consts.L7POLICIES, l7policy,
                    delete_record=True)

            listeners = status.pop(lib_consts.LISTENERS, [])
            for listener in listeners:
                self._process_status_update(
                    self.listener_repo, lib_consts.LISTENERS, listener,
                    delete_record=True)

            lbs = status.pop(consts.LOADBALANCERS, [])
            for lb in lbs:
                self._process_status_update(self.loadbalancer_repo,
                                            consts.LOADBALANCERS, lb)
        except driver_exceptions.UpdateStatusError as e:
            return {lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
                    lib_consts.FAULT_STRING: e.fault_string,
                    lib_consts.STATUS_OBJECT: e.status_object,
                    lib_consts.STATUS_OBJECT_ID: e.status_object_id}
        except Exception as e:
            return {lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
                    lib_consts.FAULT_STRING: str(e)}
        return {lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_OK}

    def update_listener_statistics(self, statistics):
        """Update listener statistics.

        :param statistics: Statistics for listeners:
              id (string): ID for listener.
              active_connections (int): Number of currently active connections.
              bytes_in (int): Total bytes received.
              bytes_out (int): Total bytes sent.
              request_errors (int): Total requests not fulfilled.
              total_connections (int): The total connections handled.
        :type statistics: dict
        :raises: UpdateStatisticsError
        :returns: None
        """
        listener_stats = statistics.get(lib_consts.LISTENERS, [])
        stats_objects = []
        for stat in listener_stats:
            try:
                stats_obj = data_models.ListenerStatistics(
                    listener_id=stat['id'],
                    bytes_in=stat['bytes_in'],
                    bytes_out=stat['bytes_out'],
                    active_connections=stat['active_connections'],
                    total_connections=stat['total_connections'],
                    request_errors=stat['request_errors'],
                    received_time=time.time()
                )
                stats_objects.append(stats_obj)
            except Exception as e:
                return {
                    lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
                    lib_consts.FAULT_STRING: str(e),
                    lib_consts.STATS_OBJECT: lib_consts.LISTENERS}

        # Provider drivers other than the amphora driver do not have
        # an amphora ID, use the listener ID again here to meet the
        # constraint requirement.
        try:
            if stats_objects:
                stats_base.update_stats_via_driver(stats_objects)
        except Exception as e:
            return {
                lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_FAILED,
                lib_consts.FAULT_STRING: str(e),
                lib_consts.STATS_OBJECT: lib_consts.LISTENERS}
        return {lib_consts.STATUS_CODE: lib_consts.DRVR_STATUS_CODE_OK}
