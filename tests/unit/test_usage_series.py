"""Usage series above 1x: timeline, projection, reuse, writes and run.json accounting."""
import copy
import json
import pickle
import queue
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest
from kubernetes.client.rest import ApiException

from test_run_lifecycle import lifecycle, usage_parent  # noqa: F401  (fixture)
from test_usage_process_pickling import send_to_child
from test_usage_resource_cache import pod as cached_pod
from util.k8s_objects import pod_usage_annotations as annotations
from workload.manager import WorkloadManager
from workload.usage.usage_assignment import UsageAssignmentEngine
from workload.usage.usage_manager import UsageManager
from workload.usage.usage_timeline import build_usage_timeline, usage_action_map

STEP = 300
WORKLOAD = ('ns', 'app')
ORIGIN = 1000.0
FACTOR = 10


# ---------------------------------------------------------------- timeline


def trace(*steps, name='app'):
    """Replay entries: each step is (timestamp, [pods of each set-usage action])."""
    return [dict(timestamp=timestamp, workload_actions=[
        dict(action='set-usage', namespace='ns', name=name, pods=pods) for pods in actions])
        for timestamp, actions in steps]


def test_timeline_groups_actions_by_workload_and_step_in_trace_order():
    emulation = trace((0, [{'r1': dict(cpu=.1, memory=10.7)}]),
                      (600, [{'r1': dict(cpu=.2, memory=20)}, {'r2': dict(cpu=.3, memory=30)}]),
                      (900, []))
    emulation.append(dict(timestamp=300, workload_actions=[
        dict(action='set-usage', namespace='ns', name='other', pods={'x': dict(cpu=1, memory=1)}),
        dict(action='scale', namespace='ns', name='app', pods=2)]))
    timeline, step, reason = build_usage_timeline(emulation)
    assert (step, reason) == (STEP, None)
    # Memory is converted with int(), cpu kept as delivered.
    assert timeline[WORKLOAD] == ((0, ((('r1', .1, 10),),)),
                                  (600, ((('r1', .2, 20),), (('r2', .3, 30),))))
    assert timeline[('ns', 'other')] == ((300, ((('x', 1, 1),),)),)
    assert usage_action_map('ns', timeline[WORKLOAD][0][1][0]) == {('ns', 'r1'): dict(cpu=.1, memory=10)}
    assert pickle.loads(pickle.dumps(timeline)) == timeline


@pytest.mark.parametrize('timestamps', [[0, 300, 500], [0, 300.5], [0], [-300, 0]])
def test_timeline_without_a_common_step_is_disabled(timestamps):
    timeline, step, reason = build_usage_timeline(
        trace(*[(timestamp, [{'r': dict(cpu=1, memory=1)}]) for timestamp in timestamps]))
    assert timeline is None and step is None and reason


# ---------------------------------------------------------------- projection


def usage(**pods):
    return {('ns', name): dict(cpu=cpu, memory=memory) for name, (cpu, memory) in pods.items()}


def emulated(*names, cpu=None):
    keys = {('ns', name) for name in names}
    limits = {key: ({'cpu': cpu} if cpu is not None else {}) for key in keys}
    return keys, limits


SCENARIOS = {
    # same number of real and emulated pods
    'one-to-one': (('e1', 'e2'), [usage(r1=(.1, 10), r2=(.2, 20)), usage(r1=(.3, 30), r2=(.4, 40))]),
    # more real pods than emulated pods
    'compression': (('e1',), [usage(r1=(.1, 10), r2=(.2, 20)), usage(r1=(.3, 30), r2=(.5, 50))]),
    # more emulated pods than real pods
    'expansion': (('e1', 'e2', 'e3'), [usage(r1=(.1, 10)), usage(r1=(.6, 60))]),
}


@pytest.mark.parametrize('scenario', sorted(SCENARIOS))
def test_projection_matches_the_next_real_resolution_and_changes_no_state(scenario):
    names, (first, second) = SCENARIOS[scenario]
    pods, limits = emulated(*names, cpu=2)
    engine = UsageAssignmentEngine()
    engine.resolve(WORKLOAD, first, limits, pods)
    before = copy.deepcopy(engine.state)
    series, digests = engine.project(WORKLOAD, 0, STEP, 2 * STEP, {STEP: [second]}, limits, pods)
    assert engine.state == before
    real = engine.resolve(WORKLOAD, second, limits, pods)
    for pod in pods:
        assert series[pod][1] == (STEP, real[pod]['cpu'], real[pod]['memory'])
        # A step without action keeps the previous assignment.
        assert series[pod][2][1:] == series[pod][1][1:]
    assert digests[1] == engine.mapping_digest(WORKLOAD)


def test_actions_of_one_step_are_resolved_in_order_like_the_current_path():
    pods, limits = emulated('e1', 'e2')
    a, b = usage(p1=(.1, 1), p2=(.2, 2)), usage(p2=(.3, 3))
    engine = UsageAssignmentEngine()
    engine.resolve(WORKLOAD, usage(p1=(.5, 5)), limits, pods)
    assert engine.state[WORKLOAD]['mapping'] == {('ns', 'p1'): ('ns', 'e1')}
    series, digests = engine.project(WORKLOAD, 0, STEP, STEP, {STEP: [a, b]}, limits, pods)

    current = UsageAssignmentEngine()
    current.state = copy.deepcopy(engine.state)
    current.resolve(WORKLOAD, a, limits, pods)
    final = current.resolve(WORKLOAD, b, limits, pods)
    assert current.state[WORKLOAD]['mapping'] == {('ns', 'p2'): ('ns', 'e2')}
    assert digests[1] == current.mapping_digest(WORKLOAD)
    assert {pod: values[1][1:] for pod, values in series.items()} == {
        pod: (value['cpu'], value['memory']) for pod, value in final.items()}


def test_series_covers_every_step_until_the_end_without_gaps():
    pods, limits = emulated('e1')
    engine = UsageAssignmentEngine()
    engine.resolve(WORKLOAD, usage(r=(.1, 1)), limits, pods)
    series, digests = engine.project(WORKLOAD, 600, STEP, 2400, {1500: [usage(r=(.2, 2))]}, limits, pods)
    steps = series[('ns', 'e1')]
    assert [step for step, _, _ in steps] == list(range(600, 2401, STEP))
    assert [cpu for _, cpu, _ in steps] == [.1, .1, .1, .2, .2, .2, .2]
    assert len(digests) == len(steps)


# ---------------------------------------------------------------- usage worker


class FakeTopology:
    """Cached view of one workload, as ResourceCache.snapshot returns it."""

    def __init__(self, pods):
        self.pods = list(pods)

    def snapshot(self, key, timeout=None):
        pods = [pod for pod in self.pods if key == ('ns', pod.metadata.labels['deployment'])]
        return NS(key=key, pods=NS(items=pods), keys={('ns', pod.metadata.name) for pod in pods},
                  signature=UsageManager.pods_signature(NS(items=pods)), deployment_uid='d',
                  deployment_generation=1, deployment_replicas=len(pods), absence_confirmed=False)

    def pod_uid(self, key):
        return next((pod.metadata.uid for pod in self.pods if ('ns', pod.metadata.name) == key), None)


def timeline_of(*steps):
    """Timeline of the app workload: (timestamp, [pods of each action])."""
    timeline, step, reason = build_usage_timeline(trace(*steps))
    assert reason is None
    return timeline, step


STEPS = [(0, [{'r1': dict(cpu=.1, memory=10), 'r2': dict(cpu=.2, memory=20)}]),
         (300, [{'r1': dict(cpu=.3, memory=30), 'r2': dict(cpu=.4, memory=40)}]),
         (600, [{'r1': dict(cpu=.5, memory=50), 'r2': dict(cpu=.6, memory=60)}]),
         (900, [{'r1': dict(cpu=.7, memory=70), 'r2': dict(cpu=.8, memory=80)}])]


def series_worker(steps=STEPS, pods=None, timed=True):
    timeline, step = timeline_of(*steps)
    worker = UsageManager(queue.Queue(), status_queue=queue.Queue(),
                          usage_timeline=timeline if timed else None, usage_step=step if timed else None)
    worker.k8s_api = Mock()
    worker.assignment_engine = UsageAssignmentEngine()
    worker.resource_cache = FakeTopology(pods if pods is not None else
                                         [cached_pod('e1', 'app', uid='u1'), cached_pod('e2', 'app', uid='u2')])
    worker.wall_time = lambda: 10 ** 12
    return worker


def event(timestamp, steps=STEPS, index=0, timing=True, **overrides):
    pods = dict(steps)[timestamp][index]
    result = dict(namespace='ns', name='app', pods=pods)
    if timing:
        result['replay_timing'] = dict(dict(trace_timestamp=timestamp, origin_unix=ORIGIN, speed_factor=FACTOR,
                                            scheduled_monotonic=0, origin_monotonic=0), **overrides)
    return result


def written(worker):
    """(pod, annotations) of every usage patch issued, in order."""
    calls = worker.k8s_api.patch_namespaced_pod.call_args_list
    result = [(call.kwargs['name'], call.kwargs['body']['metadata']['annotations']) for call in calls]
    worker.k8s_api.patch_namespaced_pod.reset_mock()
    return [item for item in result if item[1] != annotations.clear_patch()['metadata']['annotations']]


def test_first_event_writes_one_series_per_pod_with_the_event_clock():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    patches = written(worker)
    assert sorted(name for name, _ in patches) == ['e1', 'e2']
    for _, body in patches:
        assert body[annotations.ORIGIN] == '1000.0' and body[annotations.FACTOR] == '10'
        assert body[annotations.STEP] == '300'
        assert [key for key in body if key.startswith(annotations.CPU_STEP_PREFIX)] == [
            annotations.cpu_step_key(step) for step in (0, 300, 600, 900)]
    e1 = dict(patches)['e1']
    assert e1[annotations.cpu_step_key(0)] == '100000u' and e1[annotations.cpu_step_key(900)] == '700000u'
    assert e1[annotations.CPU] == '700000u' and e1[annotations.MEMORY] == '70'
    assert worker.series['projections'] == dict(first=1, topology=0, divergence=0)
    assert worker.series['writes'] == 2 and worker.series['steps_written'] == 8
    assert worker.series['max_steps'] == 4 and worker.series['max_patch_bytes'] > 0
    assert worker.written_usage[('ns', 'e1')][:5] == ('u1', 'app', ORIGIN, FACTOR, 0)


def test_next_event_with_the_same_topology_is_covered_and_keeps_pod_accounting():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    written(worker)
    # A pod managed before and gone from the workload is still cleared.
    worker.resource_cache.pods.append(cached_pod('old', 'other', uid='u0'))
    worker.managed_pods_by_workload[WORKLOAD].add(('ns', 'old'))
    worker.handle_set_usage_event(event(300))
    bodies = [(call.kwargs['name'], call.kwargs['body'])
              for call in worker.k8s_api.patch_namespaced_pod.call_args_list]
    assert bodies == [('old', annotations.clear_patch())]
    assert worker.series['covered_events'] == 1
    assert worker.series['projections'] == dict(first=1, topology=0, divergence=0)
    assert worker.skipped['patch-usage'] == 2
    assert worker.managed_pods_by_workload[WORKLOAD] == {('ns', 'e1'), ('ns', 'e2')}
    assert worker.managed_pod_uids[('ns', 'e1')] == 'u1'
    messages = [worker.status_queue.get_nowait() for _ in range(worker.status_queue.qsize())]
    assert [m['stats']['covered_events'] for m in messages if m['kind'] == 'series'][-1] == 1


def test_two_actions_in_one_step_do_not_project_again():
    steps = [STEPS[0], (300, [{'r1': dict(cpu=.3, memory=30)}, {'r2': dict(cpu=.4, memory=40)}]), STEPS[2]]
    worker = series_worker(steps)
    worker.handle_set_usage_event(event(0, steps))
    written(worker)
    worker.handle_set_usage_event(event(300, steps, index=0))
    worker.handle_set_usage_event(event(300, steps, index=1))
    assert written(worker) == []
    assert worker.series['projections'] == dict(first=1, topology=0, divergence=0)
    assert worker.series['covered_events'] == 1


def test_same_values_with_another_mapping_project_again():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    written(worker)
    # Other real pods with the same usage: same values, different mapping.
    renamed = dict(event(300), pods={'r3': dict(cpu=.3, memory=30), 'r4': dict(cpu=.4, memory=40)})
    worker.handle_set_usage_event(renamed)
    assert worker.series['projections'] == dict(first=1, topology=0, divergence=1)
    assert worker.series['covered_events'] == 0


def test_lost_write_is_retried_from_the_stored_projection():
    worker = series_worker()
    def patch(**kwargs):
        if kwargs['name'] == 'e2':
            raise ApiException(status=500)
    worker.k8s_api.patch_namespaced_pod.side_effect = patch
    with pytest.raises(RuntimeError):
        worker.handle_set_usage_event(event(0))
    assert ('ns', 'e2') not in worker.written_usage
    written(worker)
    worker.k8s_api.patch_namespaced_pod.side_effect = None
    worker.handle_set_usage_event(event(300))
    [(name, body)] = written(worker)
    assert name == 'e2' and annotations.cpu_step_key(0) not in body
    assert body[annotations.cpu_step_key(300)] == '400000u'
    assert worker.series['projections'] == dict(first=1, topology=0, divergence=0)
    assert worker.series['covered_events'] == 0


def test_unpredicted_real_change_rewrites_only_pods_whose_series_changed():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    written(worker)
    changed = dict(event(300), pods={'r1': dict(cpu=.3, memory=30), 'r2': dict(cpu=.9, memory=90)})
    worker.handle_set_usage_event(changed)
    [(name, body)] = written(worker)
    assert name == 'e2' and body[annotations.cpu_step_key(300)] == '900000u'
    assert body[annotations.cpu_step_key(600)] == '600000u'
    assert worker.series['projections'] == dict(first=1, topology=0, divergence=1)
    assert worker.skipped['patch-usage'] == 1


def test_new_uid_with_the_same_name_projects_again_and_rewrites_that_pod():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    written(worker)
    worker.resource_cache.pods[1] = cached_pod('e2', 'app', uid='u2-new')
    worker.handle_set_usage_event(event(300))
    [(name, _)] = written(worker)
    assert name == 'e2'
    assert worker.series['projections'] == dict(first=1, topology=1, divergence=0)
    assert worker.written_usage[('ns', 'e2')][0] == 'u2-new'


def test_limit_change_on_one_pod_projects_again_and_skips_unchanged_series():
    steps = STEPS[:2]
    worker = series_worker(steps)
    worker.handle_set_usage_event(event(0, steps))
    written(worker)
    # A limit far above the usage changes the topology but no value.
    worker.resource_cache.pods[0] = cached_pod('e1', 'app', uid='u1', cpu='4')
    worker.handle_set_usage_event(event(300, steps))
    assert written(worker) == []
    assert worker.series['projections'] == dict(first=1, topology=1, divergence=0)
    assert worker.series['covered_events'] == 0


@pytest.mark.parametrize('error', [ApiException(status=404), ApiException(status=403)])
def test_failed_or_missing_pod_write_leaves_no_record_and_is_written_again(error):
    worker = series_worker()
    worker.k8s_api.patch_namespaced_pod.side_effect = error
    try:
        worker.handle_set_usage_event(event(0))
    except RuntimeError:
        assert error.status != 404
    assert worker.written_usage == {} and worker.series['writes'] == 0
    written(worker)
    worker.k8s_api.patch_namespaced_pod.side_effect = None
    worker.handle_set_usage_event(event(300))
    assert sorted(name for name, _ in written(worker)) == ['e1', 'e2']


def test_events_without_replay_timing_or_at_1x_write_static_usage():
    worker = series_worker()
    worker.handle_set_usage_event(event(0, timing=False))
    patches = written(worker)
    assert len(patches) == 2
    for _, body in patches:
        assert annotations.ORIGIN in body and body[annotations.ORIGIN] is None
        assert not any(key.startswith(annotations.CPU_STEP_PREFIX) for key in body)
    worker = series_worker(timed=False)
    worker.handle_set_usage_event(event(0, speed_factor=1))
    patches = written(worker)
    assert len(patches) == 2 and all(body[annotations.ORIGIN] is None for _, body in patches)
    assert worker.series['enabled'] is False and worker.series['writes'] == 0


@pytest.mark.parametrize('now, early', [(ORIGIN + 300 / FACTOR - 1, 2), (ORIGIN + 300 / FACTOR, 0),
                                        (ORIGIN + 300 / FACTOR + 5, 0)])
def test_series_accepted_before_its_first_step_counts_as_early(now, early):
    worker = series_worker()
    worker.wall_time = lambda: now
    worker.handle_set_usage_event(dict(event(300), replay_timing=dict(
        trace_timestamp=300, origin_unix=ORIGIN, speed_factor=FACTOR)))
    assert worker.series['early_writes'] == early


def test_periodic_reconciliation_uses_the_last_event_step_and_clock():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    worker.handle_set_usage_event(event(300))
    written(worker)
    worker.resource_cache.pods[0] = cached_pod('e1', 'app', uid='u1-new')
    worker.reconcile_tracked_workload(WORKLOAD)
    [(name, body)] = written(worker)
    assert name == 'e1' and annotations.cpu_step_key(0) not in body
    assert body[annotations.cpu_step_key(300)] == '300000u' and body[annotations.ORIGIN] == '1000.0'


def test_cleanup_drops_series_state():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    worker.cleanup_workload(WORKLOAD)
    assert WORKLOAD not in worker.projections and WORKLOAD not in worker.last_usage_timing
    assert WORKLOAD not in worker.step_events and worker.written_usage == {}


def test_timeline_reaches_the_usage_process_once_at_start():
    timeline, step = timeline_of(*STEPS)
    child = send_to_child(UsageManager(None, usage_timeline=timeline, usage_step=step))
    assert child.usage_timeline == timeline and child.usage_step == STEP and child.usage_last_step == 900
    with pytest.raises(ValueError):
        UsageManager(None, usage_timeline=timeline)


# ---------------------------------------------------------------- coordinator and run.json


def workload_manager(tmp_path, monkeypatch, timestamps, factor):
    path = tmp_path / 'workload.json'
    path.write_text(json.dumps({'emulation': trace(
        *[(timestamp, [{'r': dict(cpu=1, memory=1)}]) for timestamp in timestamps])}))
    monkeypatch.setattr('workload.manager.K8SAPI', Mock())
    monkeypatch.setattr('workload.manager.multiprocessing.Queue', Mock())
    return WorkloadManager(path, 'dynamic', False, factor)


@pytest.mark.parametrize('factor, enabled', [(1, False), (2, True), (10, True)])
def test_workload_manager_passes_the_timeline_only_above_1x(tmp_path, monkeypatch, factor, enabled):
    instance = workload_manager(tmp_path, monkeypatch, [0, 300, 900], factor)
    usage = instance.usage_manager
    assert (usage.usage_timeline is not None) == enabled
    assert usage.usage_step == (STEP if enabled else None)
    series = instance.usage_progress['series']
    assert series['enabled'] == enabled and series['step'] == usage.usage_step


def test_off_grid_trace_disables_series_and_keeps_static_usage(tmp_path, monkeypatch):
    instance = workload_manager(tmp_path, monkeypatch, [0, 300, 500], 10)
    assert instance.usage_manager.usage_timeline is None
    series = instance.usage_progress['series']
    assert series['enabled'] is False and 'not multiples' in series['reason']


def test_series_message_reaches_progress_without_error():
    stats = dict(enabled=True, step=STEP, reason=None, writes=4, steps_written=12, max_steps=4,
                 max_patch_bytes=900, projections=dict(first=1, topology=0, divergence=0),
                 covered_events=2, early_writes=0)
    parent = usage_parent([dict(kind='series', stats=stats)])
    parent.check_usage()
    assert parent.usage_progress['series'] == stats
    assert parent.usage_progress['errors'] == []


def series_progress(**fields):
    return dict(dict(enabled=True, step=STEP, reason=None, writes=0, steps_written=0, max_steps=0,
                     max_patch_bytes=0, projections=dict(first=0, topology=0, divergence=0),
                     covered_events=0, early_writes=0), **fields)


def with_workload_lag(result, lag):
    def replay(clock):
        result.workload_manager.replay_diagnostics.entry(
            0, 20, clock.deadline(20), clock.deadline(20) + lag, 2, True)
    result.workload_manager.emulation.side_effect = replay


def test_run_report_has_series_and_usage_topology_skew(lifecycle):
    result, report, now = lifecycle
    result.workload_manager.usage_progress['series'] = series_progress(writes=3)
    with_workload_lag(result, 30)
    result.run()
    data = json.loads(report.path.read_text())
    assert data['progress']['usage']['series']['writes'] == 3
    # Speed factor 2: one step is 150 real seconds.
    assert data['usage_topology_skew'] == dict(max_real=30, mean_real=30, max_steps=.2, mean_steps=.2,
                                               limit_real=150, exceeded=False)
    assert not any('topology' in warning['message'] for warning in data['warnings'])


def test_workload_lag_beyond_one_step_is_a_fidelity_warning(lifecycle):
    result, report, now = lifecycle
    result.workload_manager.usage_progress['series'] = series_progress()
    with_workload_lag(result, 200)
    result.run()
    data = json.loads(report.path.read_text())
    assert data['usage_topology_skew']['exceeded'] is True
    assert any('earlier steps' in warning['message'] for warning in data['warnings'])


def test_early_writes_are_a_fidelity_warning(lifecycle):
    result, report, now = lifecycle
    result.workload_manager.usage_progress['series'] = series_progress(early_writes=2)
    result.run()
    assert any('before their first step' in w['message'] for w in report.data['warnings'])


def test_series_without_early_writes_or_lag_add_no_warning(lifecycle):
    result, report, now = lifecycle
    result.workload_manager.usage_progress['series'] = series_progress(writes=2)
    result.run()
    assert report.data['warnings'] == []


@pytest.mark.parametrize('factor, warned', [(2, True), (1, False)])
def test_disabled_series_is_a_warning_above_1x(lifecycle, factor, warned):
    result, report, now = lifecycle
    result.speed_factor = factor
    result.workload_manager.usage_progress['series'] = dict(series_progress(), enabled=False, step=None,
                                                            reason='off grid')
    result.snapshot()
    assert any('usage series disabled' in w['message'] and 'off grid' in w['message']
               for w in report.data['warnings']) == warned
    assert 'usage_topology_skew' not in report.data


def test_pod_missing_from_the_real_assignment_matches_a_projected_zero():
    worker = series_worker()
    worker.handle_set_usage_event(event(0))
    stored = worker.projections[WORKLOAD]
    stored.values[('ns', 'e3')] = (('0u', '0'),) * len(stored.digests)
    assignment = worker.assignment_engine.state[WORKLOAD]['last_assignment']
    assert worker.projection_reason(WORKLOAD, stored, 0, assignment, stored.signature) is None
    stored.values[('ns', 'e3')] = (('1u', '0'),) * len(stored.digests)
    assert worker.projection_reason(WORKLOAD, stored, 0, assignment, stored.signature) == 'divergence'
