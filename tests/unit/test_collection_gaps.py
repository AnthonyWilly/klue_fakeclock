"""KWOK usage points missing from the grid are reported, never retried or hidden."""
import csv
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

from collector import CollectionCursor, CollectionError
from manager import Manager
from util.k8s_objects.servicemonitor_generator import ServiceMonitorGenerator
from test_collection_windows import METRICS, make_collector, samples

MEMORY = 'container_memory_working_set_bytes'


def grid_queries(collector, missing=None, ends=None):
    """Full grid for every series, minus `missing[metric]` points or after `ends[metric]`."""
    missing = missing or {}
    ends = ends or {}
    def query(metric, begin, end):
        source = metric.startswith('timestamp(')
        name = metric[len('timestamp('):-1] if source else metric
        if name.startswith('karpenter'):
            return []
        cursor = CollectionCursor(begin, collector.step)
        times = [cursor.timestamp(i) for i in range(cursor.window(end)[2] + 1)]
        times = [t for t in times if t not in missing.get(name, ()) and t <= ends.get(name, float('inf'))]
        results = samples(name, times) if times else []
        if source:
            for result in results:
                result['values'] = [[ts, str(ts)] for ts, _ in result['values']]
        return results
    collector.request_metrics = Mock(side_effect=query)


def test_interior_hole_in_kwok_usage_is_counted_and_data_still_exported(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector, missing={MEMORY: {1012.0}})
    collector.collect(1000, 1024, tmp_path / 'csv')
    rows = list(csv.DictReader((tmp_path / 'csv' / f'{MEMORY}.csv').open()))
    assert [float(row['timestamp']) for row in rows] == [1000, 1006, 1018, 1024]
    summary = collector.gap_summary(origin_unix=1000, speed_factor=5)
    assert summary == dict(missing_points=1, series=1, instants=1,
                           worst=[dict(timestamp=1012.0, series=1, logical=60.0)])


def test_hole_across_batch_boundary_is_counted_once(tmp_path):
    collector = make_collector(tmp_path, 6)
    output = tmp_path / 'csv'
    grid_queries(collector)
    collector.collect(1000, 1006, output)
    # 1012 and 1018 missing; the series resumes in the next batch.
    grid_queries(collector, missing={MEMORY: {1012.0, 1018.0}})
    collector.collect(1012, 1024, output)
    # Re-collecting already written points adds nothing.
    collector.collect(1012, 1024, output)
    assert collector.gap_summary()['missing_points'] == 2
    assert collector.gap_summary()['instants'] == 2


def test_series_that_ends_is_not_a_gap(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector, ends={MEMORY: 1006.0})
    collector.collect(1000, 1024, tmp_path / 'csv')
    assert collector.gap_summary()['missing_points'] == 0


def test_usage_from_other_origins_is_not_checked(tmp_path):
    # Kubelet/cAdvisor series keep their own cadence; only KWOK targets are checked.
    collector = make_collector(tmp_path, 6)
    collector._kwok_jobs.clear()
    grid_queries(collector, missing={MEMORY: {1012.0}})
    collector.collect(1000, 1024, tmp_path / 'csv')
    assert collector.gap_summary()['missing_points'] == 0


def test_failed_batch_does_not_count_gaps_and_retry_counts_once(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector, missing={MEMORY: {1012.0}})
    query = collector.request_metrics.side_effect
    calls = []
    def failing(metric, begin, end):
        if metric.startswith('timestamp(') and not calls:
            calls.append(metric)
            raise CollectionError('transient')
        return query(metric, begin, end)
    collector.request_metrics = Mock(side_effect=failing)
    with pytest.raises(CollectionError):
        collector.collect(1000, 1024, tmp_path / 'csv')
    assert collector.gap_summary()['missing_points'] == 0
    collector.collect(1000, 1024, tmp_path / 'csv')
    assert collector.gap_summary()['missing_points'] == 1


def test_scrape_health_is_exported_and_its_failure_only_warns(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector)
    query = collector.request_metrics.side_effect
    collector.collect(1000, 1012, tmp_path / 'csv')
    health = [call.args[0] for call in collector.request_metrics.call_args_list if call.args[0].startswith(('up', 'scrape'))]
    assert health == ['up{job=~"kwok\\\\-controller"}', 'scrape_duration_seconds{job=~"kwok\\\\-controller"}']
    assert (tmp_path / 'csv' / 'kwok_up.csv').exists()
    assert (tmp_path / 'csv' / 'kwok_scrape_duration_seconds.csv').exists()

    def broken(metric, begin, end):
        if metric.startswith(('up', 'scrape')):
            raise CollectionError('down')
        return query(metric, begin, end)
    collector.request_metrics = Mock(side_effect=broken)
    collector.collect(1018, 1024, tmp_path / 'csv')
    assert any('KWOK scrape health unavailable' in warning for warning in collector.warnings)
    rows = list(csv.DictReader((tmp_path / 'csv' / f'{METRICS[0]}.csv').open()))
    assert float(rows[-1]['timestamp']) == 1024


def test_service_monitor_labels_each_node_target():
    endpoint = ServiceMonitorGenerator(3).generate_service_monitor('ip-10-0-0-1')['spec']['endpoints'][0]
    assert endpoint['relabelings'] == [dict(action='replace', targetLabel='kwok_node', replacement='ip-10-0-0-1')]


def report_for(gaps):
    manager = Manager.__new__(Manager)
    manager.collector = NS(gap_summary=lambda origin, factor: gaps, warnings=[])
    manager.clock = NS(origin_unix=1000, origin_monotonic=None)
    manager.speed_factor = 5
    manager.collection_diagnostics = dict(complete=True, errors=[], error_count=0)
    manager.collection_error = None
    manager.report = Mock()
    return manager


@pytest.mark.parametrize('points,issues', [(0, 0), (3, 1)])
def test_manager_reports_gaps_as_collection_error(points, issues):
    gaps = dict(missing_points=points, series=2, instants=1, worst=[dict(timestamp=1012.0, series=2, logical=60.0)])
    manager = report_for(gaps)
    manager.record_sample_gaps(final=True)
    assert manager.collection_diagnostics['sample_gaps'] == gaps
    assert manager.collection_diagnostics['complete'] is True
    calls = manager.report.issue.call_args_list
    assert len(calls) == issues
    if issues:
        assert calls[0].kwargs['component'] == 'collector'
        assert not calls[0].kwargs.get('warning')
        assert '1 grid instants' in calls[0].args[0]
