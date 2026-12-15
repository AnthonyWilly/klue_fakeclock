"""Usage writes: skip what cannot change the cluster, scale writers, discard responses."""
import json
import queue
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest
from kubernetes.client.rest import ApiException

from test_run_lifecycle import usage_parent
from test_usage_resource_cache import caches, pod as cached_pod  # noqa: F401  (fixture)
from util.k8s_objects import pod_usage_annotations as annotations
from workload.manager import WorkloadManager
from workload.usage.usage_manager import UsageManager, usage_api_concurrency, usage_event_workers

KEY = ('ns', 'p0')
WORKLOAD = ('ns', 'app')


class FakeCache:
    """Raw pod presence by name, as the resource cache indexes it."""

    def __init__(self, pods=None):
        self.pods = dict(pods or {})

    def pod_uid(self, key):
        return self.pods.get(key)


def worker(cache=None):
    result = UsageManager(queue.Queue(), status_queue=queue.Queue())
    result.k8s_api = Mock()
    result.assignment_engine = Mock()
    result.resource_cache = cache
    return result


def patches(result):
    return [call for call in result.k8s_api.patch_namespaced_pod.call_args_list
            if call.kwargs['body'] != annotations.clear_patch()]


def clears(result):
    return [(call.kwargs['namespace'], call.kwargs['name'])
            for call in result.k8s_api.patch_namespaced_pod.call_args_list
            if call.kwargs['body'] == annotations.clear_patch()]


def assign(result, cpu=.1, uid='u1', key=KEY):
    result.apply_assignment(WORKLOAD, {key: dict(cpu=cpu, memory=10)}, {key: uid})


def skipped_messages(result):
    messages = [result.status_queue.get_nowait() for _ in range(result.status_queue.qsize())]
    return [message['stats'] for message in messages if message['kind'] == 'skipped']


def test_same_usage_on_the_same_pod_is_written_once():
    result = worker()
    assign(result)
    assign(result)
    assert len(patches(result)) == 1
    assert result.skipped == {'patch-usage': 1, 'clear-usage': 0}
    assert skipped_messages(result) == [{'patch-usage': 1, 'clear-usage': 0}]


def test_recreated_pod_with_the_same_name_is_written_again():
    result = worker()
    assign(result, uid='u1')
    assign(result, uid='u2')
    assert len(patches(result)) == 2
    assert result.skipped['patch-usage'] == 0


def test_changed_usage_is_written():
    result = worker()
    assign(result, cpu=.1)
    assign(result, cpu=.2)
    assert len(patches(result)) == 2


def test_pod_without_known_uid_is_always_written():
    result = worker()
    result.apply_assignment(WORKLOAD, {KEY: dict(cpu=.1, memory=10)})
    result.apply_assignment(WORKLOAD, {KEY: dict(cpu=.1, memory=10)})
    assert len(patches(result)) == 2


@pytest.mark.parametrize('error', [ApiException(status=404), ApiException(status=500),
                                   TimeoutError('timed out')])
def test_unconfirmed_write_leaves_no_record(error):
    result = worker()
    assign(result)
    result.k8s_api.patch_namespaced_pod.side_effect = error
    try:
        assign(result, cpu=.2)
    except RuntimeError:
        pass
    assert KEY not in result.written_usage
    result.k8s_api.patch_namespaced_pod.side_effect = None
    assign(result, cpu=.2)
    assert len(patches(result)) == 3
    assert result.skipped['patch-usage'] == 0


def test_record_is_dropped_before_a_write_is_issued():
    result = worker()
    assign(result)
    seen = []
    result.k8s_api.patch_namespaced_pod.side_effect = lambda **kw: seen.append(KEY in result.written_usage)
    assign(result, cpu=.2)
    assert seen == [False]


def test_a_b_a_writes_three_times_whatever_the_cache_annotations_show():
    # The cached pod still shows usage A: only this manager's confirmed writes count.
    stale = annotations.usage_patch(container='app', cpu='100000u', memory='10')['metadata']['annotations']
    cache = FakeCache({KEY: 'u1'})
    cache.annotations = {KEY: stale}
    result = worker(cache)
    for cpu in (.1, .2, .1):
        assign(result, cpu=cpu)
    assert [call.kwargs['body']['metadata']['annotations'][annotations.CPU] for call in patches(result)] == [
        '100000u', '200000u', '100000u']


def test_cleared_pod_is_written_again():
    result = worker()
    assign(result)
    result.clear_usage(KEY)
    assign(result)
    assert len(patches(result)) == 2


def test_clear_is_skipped_for_a_pod_the_cache_no_longer_has():
    result = worker(FakeCache())
    assign(result)
    result.apply_assignment(WORKLOAD, {}, {})
    assert clears(result) == []
    assert result.skipped['clear-usage'] == 1
    assert result.managed_pods_by_workload[WORKLOAD] == set()


def test_clear_is_skipped_for_another_incarnation_of_the_pod():
    result = worker(FakeCache({KEY: 'u2'}))
    assign(result, uid='u1')
    result.cleanup_workload(WORKLOAD)
    assert clears(result) == []
    assert result.skipped['clear-usage'] == 1


def test_clear_is_sent_for_a_pod_still_in_the_cache():
    result = worker(FakeCache({KEY: 'u1'}))
    assign(result)
    result.apply_assignment(WORKLOAD, {}, {})
    assert clears(result) == [KEY]
    assert result.skipped['clear-usage'] == 0


def test_clear_is_sent_for_a_terminating_pod(caches):
    cache = caches(pods=[cached_pod('p0', 'app', uid='u1', deleted=True)])
    result = worker(cache)
    assign(result)
    result.cleanup_workload(WORKLOAD)
    assert clears(result) == [KEY]


def test_clear_is_sent_without_a_cache():
    result = worker()
    assign(result)
    result.apply_assignment(WORKLOAD, {}, {})
    assert clears(result) == [KEY]


def test_reconciliation_passes_the_observed_uids():
    result = worker()
    result.assignment_engine = Mock()
    result.assignment_engine.resolve.return_value = {KEY: dict(cpu=.1, memory=10)}
    result.last_usage_actions[WORKLOAD] = {}
    pods = NS(items=[cached_pod('p0', 'app', uid='u1')])
    result.reconcile_workload(WORKLOAD, {KEY}, pods)
    result.reconcile_workload(WORKLOAD, {KEY}, pods)
    assert len(patches(result)) == 1
    assert result.written_usage[KEY] == ('u1', 'app', '100000u', '10')


@pytest.mark.parametrize('method', ['apply_usage', 'clear_usage'])
def test_responses_are_not_deserialized_and_are_released(method):
    result = worker()
    response = Mock()
    result.k8s_api.patch_namespaced_pod.return_value = response
    args = (KEY, {}) if method == 'apply_usage' else (KEY,)
    getattr(result, method)(*args)
    assert result.k8s_api.patch_namespaced_pod.call_args.kwargs['_preload_content'] is False
    response.drain_conn.assert_called_once_with()
    response.release_conn.assert_called_once_with()


def test_deleted_pod_is_still_accepted_without_preloading():
    result = worker()
    result.k8s_api.patch_namespaced_pod.side_effect = ApiException(status=404)
    assert result.apply_usage(KEY, {}) is False
    assert result.k8s_api.patch_namespaced_pod.call_args.kwargs['_preload_content'] is False


@pytest.mark.parametrize('factor, writers', [(.5, 4), (1, 4), (2, 8), (2.5, 10), (10, 32), (20, 32)])
def test_writers_grow_with_the_speed_factor(factor, writers):
    assert usage_api_concurrency(factor) == writers


@pytest.mark.parametrize('factor, setup, events', [(.5, 1, 1), (1, 1, 1), (2, 2, 8), (5, 5, 20), (10, 8, 32), (20, 8, 32)])
def test_event_workers_keep_the_baseline_and_follow_writers_above_1x(factor, setup, events):
    assert usage_event_workers(factor, setup) == events


@pytest.mark.parametrize('factor, writers, events', [(1, 4, 1), (2, 8, 8), (10, 32, 32), (20, 32, 32)])
def test_workload_manager_configures_usage_writers(tmp_path, monkeypatch, factor, writers, events):
    path = tmp_path / 'workload.json'
    path.write_text(json.dumps({'emulation': []}))
    monkeypatch.setattr('workload.manager.K8SAPI', Mock())
    monkeypatch.setattr('workload.manager.multiprocessing.Queue', Mock())
    instance = WorkloadManager(path, 'dynamic', False, factor)
    assert instance.usage_manager.api_concurrency == writers
    assert instance.usage_progress['api_concurrency'] == writers
    assert instance.usage_manager.event_workers == events
    assert instance.usage_progress['event_workers'] == events
    assert instance.usage_progress['skipped'] == {'patch-usage': 0, 'clear-usage': 0}


def test_usage_process_creates_its_writer_pool_and_connections_from_the_setting(monkeypatch):
    import workload.usage.usage_manager as usage_module
    from test_usage_resource_cache import make_cache
    executors = []
    class Executor(usage_module.FairExecutor):
        def __init__(self, workers):
            executors.append(workers)
            super().__init__(workers)
    events = Mock()
    events.get.return_value = 'STOP'
    monkeypatch.setattr(usage_module, 'K8SAPI', Mock())
    monkeypatch.setattr(usage_module, 'FairExecutor', Executor)
    monkeypatch.setattr(usage_module, 'ResourceCache', lambda *a, **k: make_cache(start=False))
    statuses = queue.Queue()
    usage = UsageManager(events, status_queue=statuses, api_concurrency=32)
    usage.run()
    assert executors == [32]
    usage_module.K8SAPI.assert_called_once_with(timeout=200, pool_size=32 + UsageManager.EXTRA_CONNECTIONS)
    messages = [statuses.get_nowait() for _ in range(statuses.qsize())]
    assert {m['stats']['mutation_workers'] for m in messages if m['kind'] == 'concurrency'} == {32}


def test_skipped_counters_reach_the_usage_progress():
    parent = usage_parent([dict(kind='skipped', stats={'patch-usage': 3, 'clear-usage': 2})])
    parent.check_usage()
    assert parent.usage_progress['skipped'] == {'patch-usage': 3, 'clear-usage': 2}
    assert parent.usage_progress['errors'] == []
    # Skipped writes are not API calls.
    assert 'api' not in parent.usage_progress


def test_usage_writers_must_be_positive():
    with pytest.raises(ValueError):
        UsageManager(queue.Queue(), api_concurrency=0)


@pytest.mark.parametrize('pool_size, expected', [(None, 7), (3, 7), (36, 36)])
def test_k8s_api_connection_pool_covers_concurrent_callers(monkeypatch, pool_size, expected):
    from util.k8s_api import k8s_api
    def load(client_configuration):
        client_configuration.connection_pool_maxsize = 7
    monkeypatch.setattr(k8s_api.config, 'load_kube_config', load)
    api = k8s_api.K8SAPI(pool_size=pool_size)
    assert api.v1.api_client.configuration.connection_pool_maxsize == expected
