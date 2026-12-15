"""Grid points without a valid scrape are omitted and reported; collection never stalls on them."""
import csv
import json
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

from collector import CollectionCursor, CollectionError
from manager import Manager
from run_report import RunReport
from sampling import SamplingIntervals
from test_collection_gaps import grid_queries
from test_collection_windows import METRICS, make_collector, make_coordinator, samples, targets

OWNER = 'kube_pod_owner'
CPU = 'container_cpu_usage_seconds_total'


def with_sources(collector, stale=None, absent=None):
    """Wrap the grid fake: `stale[metric]` points get an old scrape, `absent[metric]` points vanish."""
    stale, absent = stale or {}, absent or {}
    query = collector.request_metrics.side_effect
    def wrapped(metric, begin, end):
        source = metric.startswith('timestamp(')
        name = metric[len('timestamp('):-1] if source else metric
        results = query(metric, begin, end)
        for series in results:
            series['values'] = [[ts, str(ts - 1000) if source and ts in stale.get(name, ()) else value]
                                for ts, value in series['values'] if ts not in absent.get(name, ())]
        return [series for series in results if series['values']]
    collector.request_metrics = Mock(side_effect=wrapped)


def times(path):
    return [float(row['timestamp']) for row in csv.DictReader(path.open())]


def test_stale_ksm_point_is_omitted_rest_written_and_cursor_advances(tmp_path, monkeypatch):
    result = make_coordinator(tmp_path, monkeypatch, end=1020)
    with_sources(result.collector, stale={OWNER: {1006.125}})
    result.collect_loop(1000.125)
    assert result.collection_error is None
    assert result.collection_diagnostics['complete']
    assert result.collection_cursor.next_index == 4
    output = tmp_path / 'output_csv_test'
    grid = [1000.125, 1006.125, 1012.125, 1018.125]
    assert times(output / f'{OWNER}.csv') == [1000.125, 1012.125, 1018.125]
    for metric in set(METRICS) - {OWNER}:
        assert times(output / f'{metric}.csv') == grid
    summary = result.collector.stale_summary()
    assert summary['missing_points'] == 1
    assert summary['by_metric'] == {OWNER: 1}
    assert summary['missing_instants_by_metric'] == {OWNER: 1}
    assert result.collector.gap_summary()['missing_points'] == 0


def test_instant_without_owner_series_is_recorded_and_other_metrics_written(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector, missing={OWNER: {1012.0}})
    collector.collect(1000, 1024, tmp_path / 'csv')
    assert times(tmp_path / 'csv' / f'{OWNER}.csv') == [1000, 1006, 1018, 1024]
    for metric in set(METRICS) - {OWNER}:
        # KWOK usage at the same instant is kept.
        assert times(tmp_path / 'csv' / f'{metric}.csv') == [1000, 1006, 1012, 1018, 1024]
    summary = collector.stale_summary(origin_unix=1000, speed_factor=5)
    assert summary == dict(missing_points=0, series=0, instants=0, missing_instants=1,
                           missing_instants_by_metric={OWNER: 1}, by_metric={},
                           worst=[dict(timestamp=1012.0, points=0, missing_metrics=[OWNER], logical=60.0)])
    assert collector.gap_summary()['missing_points'] == 0


def test_all_owner_series_stale_at_an_instant_counts_as_missing_instant(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector)
    query = collector.request_metrics.side_effect
    def two_pods(metric, begin, end):
        results = query(metric, begin, end)
        if OWNER in metric:
            other = [dict(series, metric=dict(series['metric'], pod='q'), values=list(series['values']))
                     for series in results]
            results += other
        return results
    collector.request_metrics = Mock(side_effect=two_pods)
    with_sources(collector, stale={OWNER: {1012.0}})
    collector.collect(1000, 1024, tmp_path / 'csv')
    rows = list(csv.DictReader((tmp_path / 'csv' / f'{OWNER}.csv').open()))
    assert sorted({row['pod'] for row in rows}) == ['p', 'q']
    assert 1012.0 not in [float(row['timestamp']) for row in rows]
    summary = collector.stale_summary()
    assert summary['missing_points'] == 2 and summary['series'] == 2 and summary['instants'] == 1
    assert summary['missing_instants'] == 1
    assert summary['worst'][0] == dict(timestamp=1012.0, points=2, missing_metrics=[OWNER])


def test_stale_kwok_usage_point_is_also_a_sample_gap(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector)
    with_sources(collector, stale={CPU: {1012.0}})
    collector.collect(1000, 1024, tmp_path / 'csv')
    assert 1012.0 not in times(tmp_path / 'csv' / f'{CPU}.csv')
    assert collector.stale_summary()['by_metric'] == {CPU: 1}
    assert collector.gap_summary()['missing_points'] == 1


def test_batch_repeated_after_another_failure_counts_once(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector, missing={OWNER: {1006.0}})
    with_sources(collector, stale={OWNER: {1012.0}})
    query = collector.request_metrics.side_effect
    calls = []
    def failing(metric, begin, end):
        if metric.startswith(('up', 'scrape')):
            return query(metric, begin, end)
        if metric == f'timestamp({METRICS[-1]})' and not calls:
            calls.append(metric)
            raise CollectionError('transient')
        return query(metric, begin, end)
    collector.request_metrics = Mock(side_effect=failing)
    with pytest.raises(CollectionError, match='transient'):
        collector.collect(1000, 1024, tmp_path / 'csv')
    assert collector.stale_summary()['missing_points'] == 0
    assert collector.stale_summary()['missing_instants'] == 0
    collector.collect(1000, 1024, tmp_path / 'csv')
    # Re-collecting an already written window adds nothing either.
    collector.collect(1000, 1024, tmp_path / 'csv')
    summary = collector.stale_summary()
    assert summary['missing_points'] == 1
    assert summary['missing_instants'] == 2
    assert summary['missing_instants_by_metric'] == {OWNER: 2}


@pytest.mark.parametrize('failure', ['stale', 'missing'])
def test_readiness_still_fails_on_stale_source_or_missing_metric(tmp_path, failure):
    collector = make_collector(tmp_path)
    intervals = SamplingIntervals(5)
    collector._source_policies.clear()  # Catalogue the readiness intervals only.
    def api(endpoint, params):
        if endpoint == 'targets':
            return targets(intervals)
        metric = params['query'][10:-1]
        if failure == 'missing' and metric == OWNER:
            return {'result': []}
        source = '800' if failure == 'stale' else '1000'
        return {'result': [{'metric': samples(metric, [1000])[0]['metric'], 'value': [1000, source]}]}
    collector.api = api
    match = 'stale scrape' if failure == 'stale' else f'required metrics absent.*{OWNER}'
    with pytest.raises(CollectionError, match=match):
        collector.wait_ready(intervals, timeout=0, unix_time=lambda: 1000)


def test_unresolved_origin_is_still_an_error(tmp_path):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector)
    query = collector.request_metrics.side_effect
    def unknown(metric, begin, end):
        results = query(metric, begin, end)
        if OWNER in metric:
            for series in results:
                series['metric']['instance'] = 'unknown'
        return results
    collector.request_metrics = Mock(side_effect=unknown)
    with pytest.raises(CollectionError, match='unresolved'):
        collector.collect(1000, 1024, tmp_path / 'csv')
    assert not (tmp_path / 'csv').exists()


def test_cursor_window_defaults_to_at_most_100_points():
    cursor = CollectionCursor(1000, 1)
    begin, end, last = cursor.window(5000)
    assert (begin, end, last) == (1000.0, 1099.0, 99)
    cursor.commit(last)
    assert cursor.window(5000)[:2] == (1100.0, 1199.0)


def manager_with(tmp_path, collector):
    manager = Manager.__new__(Manager)
    manager.collector = collector
    manager.clock = NS(origin_unix=1000, origin_monotonic=None)
    manager.speed_factor = 5
    manager.collection_diagnostics = dict(complete=True, errors=[], error_count=0)
    manager.report = RunReport(tmp_path / 'report')
    return manager


@pytest.mark.parametrize('omitted', [False, True])
def test_final_run_json_has_stale_points_and_error_only_when_omitted(tmp_path, omitted):
    collector = make_collector(tmp_path, 6)
    grid_queries(collector)
    if omitted:
        with_sources(collector, stale={OWNER: {1012.0}})
    collector.collect(1000, 1024, tmp_path / 'csv')
    manager = manager_with(tmp_path, collector)
    manager.record_stale_points(final=True)
    manager.report.update(collection=manager.collection_diagnostics)
    data = json.loads((tmp_path / 'report' / 'run.json').read_text())
    stale = data['collection']['stale_points']
    assert data['collection']['complete'] is True
    assert stale['missing_points'] == (1 if omitted else 0)
    assert set(stale) == {'missing_points', 'series', 'instants', 'missing_instants',
                          'missing_instants_by_metric', 'by_metric', 'worst'}
    errors = [error for error in data['errors'] if error['component'] == 'collector']
    assert len(errors) == (1 if omitted else 0)
    if omitted:
        assert errors[0]['stage'] == 'collection'
        assert stale['worst'][0]['logical'] == 60.0
