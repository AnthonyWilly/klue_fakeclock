import queue
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml
from kubernetes.client.rest import ApiException

from util.k8s_objects import pod_usage_annotations as annotations
from workload.usage.usage_manager import UsageManager

REPO = Path(__file__).resolve().parents[2]
USAGE_CRU = REPO / 'kwok-karpenter-install/configuration-files/usage-from-annotation.yaml'
INSTALL_KWOK = REPO / 'kwok-karpenter-install/install-kwok.sh'
CLOCK_KEYS = (annotations.ORIGIN, annotations.FACTOR, annotations.STEP)


def worker():
    result = UsageManager(queue.Queue())
    result.k8s_api = Mock()
    return result


def test_single_cluster_resource_usage_reads_the_annotation_keys():
    manifest = yaml.safe_load(USAGE_CRU.read_text())
    assert manifest['kind'] == 'ClusterResourceUsage'
    # No selector: one object serves every pod, so KWOK's lookup stays constant.
    assert 'selector' not in manifest['spec']
    [usage] = manifest['spec']['usages']
    assert 'containers' not in usage
    for resource, key in (('cpu', annotations.CPU), ('memory', annotations.MEMORY)):
        expression = usage['usage'][resource]['expression']
        assert f'"{annotations.CONTAINER}"' in expression and f'"{key}"' in expression
        assert 'container.name' in expression


@pytest.mark.parametrize('resource, prefix', [('cpu', annotations.CPU_STEP_PREFIX),
                                              ('memory', annotations.MEMORY_STEP_PREFIX)])
def test_cluster_resource_usage_reads_the_usage_series(resource, prefix):
    [usage] = yaml.safe_load(USAGE_CRU.read_text())['spec']['usages']
    expression = usage['usage'][resource]['expression']
    for key in CLOCK_KEYS:
        assert f'"{key}" in pod.metadata.annotations' in expression
    assert f'"{prefix}" + string(' in expression
    assert 'UnixSecond(Now())' in expression


def test_kwok_release_is_pinned():
    script = INSTALL_KWOK.read_text()
    assert 'releases/latest' not in script
    assert 'KWOK_RELEASE=v0.8.0' in script
    assert script.count('releases/download/${KWOK_RELEASE}/') == 3


def test_step_keys_use_the_plain_trace_timestamp():
    assert annotations.cpu_step_key(0) == 'klue.io/usage-cpu-0'
    assert annotations.memory_step_key(900) == 'klue.io/usage-memory-900'
    for bad in (-300, 1.5, '900', True):
        with pytest.raises(ValueError):
            annotations.cpu_step_key(bad)


def test_series_patch_writes_every_step_the_clock_and_the_last_value_as_static():
    series = {900: ('3u', '30'), 300: ('1u', '10'), 600: ('2u', '20')}
    body = annotations.series_patch('app', origin=1797341884.603, factor=10.0, step=300, series=series)
    assert body == {'metadata': {'annotations': {
        annotations.CONTAINER: 'app',
        annotations.ORIGIN: '1797341884.603',
        annotations.FACTOR: '10.0',
        annotations.STEP: '300',
        'klue.io/usage-cpu-300': '1u', 'klue.io/usage-memory-300': '10',
        'klue.io/usage-cpu-600': '2u', 'klue.io/usage-memory-600': '20',
        'klue.io/usage-cpu-900': '3u', 'klue.io/usage-memory-900': '30',
        annotations.CPU: '3u', annotations.MEMORY: '30',
    }}}


def test_series_patch_accepts_a_single_step():
    body = annotations.series_patch('app', origin=5, factor=2, step=300, series={0: ('1u', '10')})
    values = body['metadata']['annotations']
    assert (values[annotations.ORIGIN], values[annotations.FACTOR]) == ('5', '2')
    assert values[annotations.CPU] == values[annotations.cpu_step_key(0)] == '1u'


def test_series_patch_accepts_numpy_numbers():
    np = pytest.importorskip('numpy')
    body = annotations.series_patch('app', origin=np.float64(1.5), factor=np.int64(10), step=np.int64(300),
                                    series={np.int64(0): ('1u', '1'), np.int64(300): ('2u', '2')})
    values = body['metadata']['annotations']
    assert (values[annotations.ORIGIN], values[annotations.FACTOR], values[annotations.STEP]) == ('1.5', '10', '300')
    assert values['klue.io/usage-cpu-300'] == values[annotations.CPU] == '2u'


@pytest.mark.parametrize('series', [
    {},
    {300: ('1u', '1'), 900: ('3u', '3')},
    {300: ('1u', '1'), 450: ('2u', '2')},
    {150: ('1u', '1')},
    {-300: ('1u', '1'), 0: ('1u', '1')},
])
def test_series_patch_rejects_a_series_off_the_step_grid(series):
    with pytest.raises(ValueError):
        annotations.series_patch('app', origin=0.0, factor=10.0, step=300, series=series)


@pytest.mark.parametrize('kwargs', [
    dict(step=0), dict(step=300.0), dict(factor=0.0), dict(factor=float('nan')),
    dict(origin=float('inf')), dict(origin='0'),
])
def test_series_patch_rejects_an_invalid_clock(kwargs):
    args = dict(origin=0.0, factor=10.0, step=300) | kwargs
    with pytest.raises(ValueError):
        annotations.series_patch('app', series={0: ('1u', '1')}, **args)


@pytest.mark.parametrize('patch', [annotations.usage_patch('app', '1u', '1'), annotations.clear_patch()])
def test_static_and_clear_patches_drop_the_series_clock(patch):
    values = patch['metadata']['annotations']
    assert all(key in values and values[key] is None for key in CLOCK_KEYS)


def test_clear_patch_removes_the_static_usage_too():
    values = annotations.clear_patch()['metadata']['annotations']
    assert all(values[key] is None for key in (annotations.CONTAINER, annotations.CPU, annotations.MEMORY))


def test_apply_assignment_patches_one_container_usage_per_pod():
    result = worker()
    result.apply_assignment(('ns', 'app'), {('ns', 'p0'): dict(cpu=0.012345, memory=1024.4)})
    result.k8s_api.patch_namespaced_pod.assert_called_once()
    kwargs = result.k8s_api.patch_namespaced_pod.call_args.kwargs
    assert (kwargs['namespace'], kwargs['name']) == ('ns', 'p0')
    assert kwargs['body'] == {'metadata': {'annotations': {
        annotations.CONTAINER: 'app', annotations.CPU: '12345u', annotations.MEMORY: '1024',
        annotations.ORIGIN: None, annotations.FACTOR: None, annotations.STEP: None}}}
    assert result.managed_pods_by_workload[('ns', 'app')] == {('ns', 'p0')}


def test_pods_that_leave_the_assignment_get_their_usage_cleared():
    result = worker()
    result.managed_pods_by_workload[('ns', 'app')] = {('ns', 'old'), ('ns', 'p0')}
    result.apply_assignment(('ns', 'app'), {('ns', 'p0'): dict(cpu=0.1, memory=1)})
    calls = result.k8s_api.patch_namespaced_pod.call_args_list
    cleared = [call.kwargs for call in calls if call.kwargs['body'] == annotations.clear_patch()]
    assert [(c['namespace'], c['name']) for c in cleared] == [('ns', 'old')]
    assert all(value is None for value in annotations.clear_patch()['metadata']['annotations'].values())


@pytest.mark.parametrize('method', ['apply_usage', 'clear_usage'])
def test_deleted_pod_needs_no_usage(method):
    result = worker()
    result.k8s_api.patch_namespaced_pod.side_effect = ApiException(status=404)
    args = (('ns', 'gone'), {}) if method == 'apply_usage' else (('ns', 'gone'),)
    getattr(result, method)(*args)


@pytest.mark.parametrize('method', ['apply_usage', 'clear_usage'])
def test_other_api_errors_are_raised(method):
    result = worker()
    result.k8s_api.patch_namespaced_pod.side_effect = ApiException(status=500)
    args = (('ns', 'p'), {}) if method == 'apply_usage' else (('ns', 'p'),)
    with pytest.raises((RuntimeError, ApiException)):
        getattr(result, method)(*args)
