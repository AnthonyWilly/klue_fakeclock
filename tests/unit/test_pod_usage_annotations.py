import queue
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml
from kubernetes.client.rest import ApiException

from util.k8s_objects import pod_usage_annotations as annotations
from workload.usage.usage_manager import UsageManager

USAGE_CRU = (Path(__file__).resolve().parents[2]
             / 'kwok-karpenter-install/configuration-files/usage-from-annotation.yaml')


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


def test_apply_assignment_patches_one_container_usage_per_pod():
    result = worker()
    result.apply_assignment(('ns', 'app'), {('ns', 'p0'): dict(cpu=0.012345, memory=1024.4)})
    result.k8s_api.patch_namespaced_pod.assert_called_once()
    kwargs = result.k8s_api.patch_namespaced_pod.call_args.kwargs
    assert (kwargs['namespace'], kwargs['name']) == ('ns', 'p0')
    assert kwargs['body'] == {'metadata': {'annotations': {
        annotations.CONTAINER: 'app', annotations.CPU: '12345u', annotations.MEMORY: '1024'}}}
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
