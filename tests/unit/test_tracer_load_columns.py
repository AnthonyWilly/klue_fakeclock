"""The tracer reads only the columns it uses, without changing its result."""
import os

import pandas as pd
import pytest

from tracer import tracer_kwok
from tracer.tracer_kwok import TRACE_COLUMNS, TracerKWOKOnly

MOCK = os.path.join(os.path.dirname(__file__), '..', 'mock_data')
STEPS = ['preprocess_dataframes', 'select_necessary_columns',
         'merge_container_usage_with_pods_phase', 'merge_pods_state_with_resources',
         'merge_pods_resources_with_pod_owner', 'merge_pods_resources_with_replicaset_owner',
         'remove_not_considered_resources_and_namespaces', 'build_container_usage_df',
         'build_hpa_trace']


def tracer():
    path = lambda name: os.path.join(MOCK, name)
    return TracerKWOKOnly(
        path('kube_pod_container_resource_requests.csv'), path('kube_pod_container_resource_limits.csv'),
        path('container_cpu_usage_seconds_total.csv'), path('container_memory_usage_bytes.csv'),
        path('kube_pod_owner.csv'), path('kube_pod_status_phase.csv'), path('kube_replicaset_owner.csv'),
        path('instance_types.json'),
        path('kube_horizontalpodautoscaler_spec_max_replicas.csv'),
        path('kube_horizontalpodautoscaler_spec_min_replicas.csv'),
        path('kube_horizontalpodautoscaler_spec_target_metric.csv'))


def processed(monkeypatch, all_columns):
    if all_columns:
        read_csv = pd.read_csv
        monkeypatch.setattr(tracer_kwok.pd, 'read_csv',
                            lambda path, usecols=None, **kw: read_csv(path, **kw))
    t = tracer()
    t.load_data()
    monkeypatch.undo()
    for step in STEPS:
        getattr(t, step)()
    return t


def test_load_data_keeps_only_declared_columns():
    t = tracer()
    t.load_data()
    for name, columns in TRACE_COLUMNS.items():
        assert set(getattr(t, name).columns) == set(columns), name


@pytest.mark.parametrize('frame', ['df_final', 'df_container_usage', 'df_hpa_trace'])
def test_reduced_load_matches_full_load(monkeypatch, frame):
    full = getattr(processed(monkeypatch, all_columns=True), frame).reset_index(drop=True)
    reduced = getattr(processed(monkeypatch, all_columns=False), frame).reset_index(drop=True)
    pd.testing.assert_frame_equal(reduced, full)
