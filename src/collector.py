"""Export raw Prometheus samples on one replay-anchored evaluation grid."""
import collections
import csv
from decimal import Decimal, ROUND_FLOOR
import glob
import math
import os
import re
import time
import zipfile
from datetime import datetime
from sampling import SamplingIntervals, duration, parse_duration
import requests


class CollectionError(RuntimeError):
    pass


# Other metrics (including Karpenter and VPA) are optional in KWOK-only runs.
REQUIRED_METRICS = {
    'container_cpu_usage_seconds_total',
    'kube_pod_container_resource_requests', 'kube_pod_container_resource_limits',
    'kube_pod_owner', 'kube_replicaset_owner',
}
MEMORY_METRICS = {'container_memory_working_set_bytes', 'container_memory_usage_bytes'}
USAGE_METRICS = {'container_cpu_usage_seconds_total'} | MEMORY_METRICS
# Diagnostic exports of the per-node KWOK scrape outcome, keyed by output name.
KWOK_HEALTH_QUERIES = {'kwok_up': 'up', 'kwok_scrape_duration_seconds': 'scrape_duration_seconds'}


class CollectionCursor:
    """Integer indices avoid drift, skipped windows and off-grid batch starts."""
    def __init__(self, origin, step):
        self.origin = Decimal(str(origin))
        self.step = Decimal(str(step))
        self.next_index = 0

    def timestamp(self, index):
        return float(self.origin + index * self.step)

    def window(self, confirmed_end, max_points=100):
        last = int(((Decimal(str(confirmed_end)) - self.origin) / self.step).to_integral_value(rounding=ROUND_FLOOR))
        last = min(last, self.next_index + max_points - 1)
        if last < self.next_index:
            return None
        return self.timestamp(self.next_index), self.timestamp(last), last

    def commit(self, last):
        self.next_index = last + 1


class Collector:
    def __init__(self, step, metrics_file='src/metrics.txt', prometheus_host="http://localhost:30222", intervals=None):
        self.intervals = intervals or SamplingIntervals()
        self.request_deadline = None
        self.prometheus_host = prometheus_host
        self.step = float(step)
        if not math.isfinite(self.step) or self.step <= 0:
            raise ValueError('query step must be positive and finite')
        duration(self.step)
        self.step = round(self.step, 3)
        self.metrics_file = metrics_file
        self.errors = []
        self.warnings = set()
        self._last_written = {}
        self.effective_intervals = {}
        self._source_policies = {}
        # Real seconds a newly live node may wait for Prometheus to discover
        # and first scrape its KWOK target. Prometheus never backfills, so
        # holding the watermark for it only stalls export of other targets.
        self.discovery_grace = 0
        self._discovery_started = {}
        self._discovered = set()
        self.discovery_stats = dict(pending_nodes=0, max_wait=0.0, nodes_waited=0)
        # Usage series that vanish at a grid point and come back were not
        # scraped there. Prometheus never backfills, so they are reported,
        # not retried.
        self._kwok_jobs = set()
        self._gap_points = 0
        self._gap_series = set()
        self._gap_instants = collections.Counter()
        # Grid points without a valid scrape (stale or absent) are omitted and
        # reported instead of blocking collection; see omit_stale_samples.
        self._stale_points = 0
        self._stale_series = set()
        self._stale_instants = collections.Counter()
        self._stale_by_metric = collections.Counter()
        self._missing_instants = {}
        self._missing_by_metric = collections.Counter()
        # Instants already counted; a re-collected window never counts twice.
        self._stale_counted_through = -math.inf

    def log(self, message):
        print(f"[COLLECTOR] {message}")

    def read_metrics(self):
        with open(self.metrics_file, encoding='utf-8') as stream:
            return [line.strip() for line in stream if line.strip()]

    def api(self, endpoint, params=None):
        try:
            timeout = 10
            if self.request_deadline is not None:
                timeout = min(timeout, self.request_deadline - time.monotonic())
                if timeout <= 0:
                    raise CollectionError('real HTTP collection deadline exceeded')
            response = requests.get(f'{self.prometheus_host}/api/v1/{endpoint}', params=params, timeout=timeout)
            response.raise_for_status()
            data = response.json()
            if data.get('status') != 'success' or 'data' not in data:
                raise ValueError(f"Prometheus error: {data.get('error', data)}")
            if data.get('warnings'):
                raise ValueError(f"Prometheus warnings: {data['warnings']}")
            return data['data']
        except (requests.RequestException, ValueError, TypeError, AttributeError) as error:
            raise CollectionError(f'{endpoint}: {error}') from error

    def request_metrics(self, metric, start_time, end_time):
        data = self.api('query_range', dict(query=metric, start=format(start_time, '.3f'),
                        end=format(end_time, '.3f'), step=str(self.step)))
        if not isinstance(data, dict) or data.get('resultType') != 'matrix' or not isinstance(data.get('result'), list):
            raise CollectionError(f'invalid matrix response for {metric}')
        return data['result']

    @staticmethod
    def missing_metrics(available):
        """Required metrics absent from `available`; the memory alternatives count as one."""
        missing = sorted(REQUIRED_METRICS - available)
        if not (MEMORY_METRICS & available):
            missing.append('|'.join(sorted(MEMORY_METRICS)))
        return missing

    @classmethod
    def require_metrics(cls, available):
        if cls.missing_metrics(available):
            raise CollectionError(f'required metrics absent: {sorted(REQUIRED_METRICS - available)}; '
                                  f'memory available: {sorted(MEMORY_METRICS & available)}')

    def targets(self, intervals, nodes=(), allow_empty_kwok=False, monotonic=time.monotonic):
        """Inspect loaded target configuration and completed scrapes, not applied manifests."""
        data = self.api('targets', {'state': 'active'})
        kwok, ksm = [], []
        discovered = {}
        for target in data['activeTargets']:
            # Retain observed origins for historical samples after node deletion.
            identity = tuple(sorted((key, value) for key, value in target.get('labels', {}).items()
                                    if key in ('job', 'instance', 'endpoint', 'service', 'metrics_path')))
            try:
                interval = parse_duration(target['scrapeInterval'])
                timeout = parse_duration(target['scrapeTimeout'])
                if interval <= 0 or timeout <= 0 or timeout > interval:
                    raise ValueError('expected 0 < scrapeTimeout <= scrapeInterval')
                policy = (interval, timeout)
            except (KeyError, TypeError, ValueError) as error:
                policy = str(error)
            discovered.setdefault(identity, set()).add(policy)
            url = target.get('scrapeUrl', '')
            pool = target.get('scrapePool', '')
            if '/metrics/nodes/' in url:
                kwok.append(target)
                if target.get('labels', {}).get('job'):
                    self._kwok_jobs.add(target['labels']['job'])
            elif pool == 'serviceMonitor/monitoring/kube-state-metrics/0':
                ksm.append(target)
        if allow_empty_kwok and not nodes:
            # Removed nodes can leave stale discovered targets briefly. They
            # must not block export of samples already stored in Prometheus.
            kwok = []
        elif nodes:
            kwok = [t for t in kwok if any(
                f'/metrics/nodes/{node}/' in t['scrapeUrl'] for node in nodes)]
            nodes = self._discovered_nodes(nodes, kwok, monotonic)
            kwok = [t for t in kwok if any(
                f'/metrics/nodes/{node}/' in t['scrapeUrl'] for node in nodes)]
            allow_empty_kwok = allow_empty_kwok or not nodes
        if (not ksm or (not kwok and not allow_empty_kwok)
                or any(not any(f'/metrics/nodes/{node}/' in t['scrapeUrl'] for t in kwok) for node in nodes)):
            raise CollectionError('required scrape targets are not active')
        for group, interval, key in ((kwok, intervals.kwok, 'kwok'), (ksm, intervals.ksm, 'kube_state_metrics')):
            for target in group:
                if (target.get('health') != 'up' or parse_duration(target['scrapeInterval']) != interval
                        or parse_duration(target['scrapeTimeout']) > interval):
                    raise CollectionError(f'{key} target not ready at requested interval {duration(interval)}')
            self.effective_intervals[key] = interval
        for identity, policies in discovered.items():
            self._source_policies.setdefault(identity, set()).update(policies)
        timestamps = []
        for target in kwok + ksm:
            timestamps.append(datetime.fromisoformat(target['lastScrape'].replace('Z', '+00:00')).timestamp())
        return min(timestamps)

    def _discovered_nodes(self, nodes, kwok, monotonic):
        """Drop nodes whose target is not yet discovered or scraped, within the grace.

        A target that was never scraped holds no samples before its first
        scrape, so confirming the other targets loses nothing. A node still
        undiscovered after the grace is reported as a collection failure.
        """
        if self.discovery_grace <= 0:
            return list(nodes)
        now = monotonic()
        ready, pending = [], []
        for node in nodes:
            matches = [t for t in kwok if f'/metrics/nodes/{node}/' in t['scrapeUrl']]
            if node in self._discovered or (matches and not any(t.get('health') == 'unknown' for t in matches)):
                # Once scraped, a node is required strictly, as without the grace.
                ready.append(node)
                self._discovered.add(node)
                started = self._discovery_started.pop(node, None)
                if started is not None:
                    self.discovery_stats['nodes_waited'] += 1
                    self.discovery_stats['max_wait'] = max(self.discovery_stats['max_wait'], now - started)
                continue
            started = self._discovery_started.setdefault(node, now)
            if now - started > self.discovery_grace:
                raise CollectionError(f'scrape target for node {node} not discovered after '
                                      f'{self.discovery_grace:g}s')
            pending.append(node)
        for node in set(self._discovery_started) - set(nodes):
            del self._discovery_started[node]
        self.discovery_stats['pending_nodes'] = len(pending)
        return ready

    def source_policy(self, labels):
        """Resolve scrape identity without treating workload labels as target labels."""
        origin = {key: labels[key] for key in ('job', 'instance', 'endpoint', 'service', 'metrics_path')
                  if key in labels}
        policies = set()
        if origin.get('job') and origin.get('instance'):
            for identity, candidates in self._source_policies.items():
                target = dict(identity)
                if (all(target.get(key) == origin[key] for key in ('job', 'instance'))
                        and all(origin[key] == target[key] for key in origin.keys() & target.keys())):
                    policies.update(candidates)
        if not policies:
            raise CollectionError(f'unresolved scrape origin: {origin}')
        if any(isinstance(policy, str) for policy in policies):
            raise CollectionError(f'invalid scrape configuration for origin {origin}: {policies}')
        if len(policies) != 1:
            raise CollectionError(f'ambiguous scrape origin {origin}: {sorted(policies)}')
        return origin, next(iter(policies))

    @staticmethod
    def is_stale(policy, timestamp, source):
        """A grid point is stale when its source scrape is absent or older than interval + timeout."""
        interval, timeout = policy
        return source is None or not math.isfinite(source) or timestamp - source > interval + timeout + .001

    def validate_source_age(self, metric, origin, policy, timestamp, source):
        interval, timeout = policy
        max_age = interval + timeout
        if self.is_stale(policy, timestamp, source):
            raise CollectionError(f'{metric}: missing or stale scrape at {timestamp}; '
                                  f'origin={origin}, max_age={max_age}s')

    def wait_ready(self, intervals, nodes=(), timeout=180, monotonic=time.monotonic, wait=time.sleep, unix_time=time.time):
        previous_deadline = self.request_deadline
        self.request_deadline = time.monotonic() + timeout
        try:
            deadline = monotonic() + timeout
            last_error = None
            while True:
                try:
                    self.targets(intervals, nodes)
                    available = set()
                    for metric in self.read_metrics():
                        if metric in REQUIRED_METRICS | MEMORY_METRICS:
                            data = self.api('query', {'query': f'timestamp({metric})'})
                            values = data.get('result', [])
                            for item in values:
                                value = item.get('value')
                                origin, policy = self.source_policy(item['metric'])
                                # Age at the query's evaluation time, like the
                                # collection grid: the HTTP round trip and the
                                # parsing of thousands of series are not scrape lag.
                                evaluated = float(value[0]) if value else unix_time()
                                self.validate_source_age(metric, origin, policy, evaluated,
                                                         float(value[1]) if value else None)
                            if values:
                                available.add(metric)
                    self.require_metrics(available)
                    return dict(self.effective_intervals)
                except (CollectionError, KeyError, TypeError, ValueError) as error:
                    if monotonic() >= deadline:
                        # The deadline often expires inside a request; keep the
                        # condition that actually kept readiness from passing.
                        cause = f'{error}; last readiness failure: {last_error}' if last_error else error
                        raise CollectionError(f'observability readiness timed out: {cause}') from error
                    last_error = error
                    wait(min(1, max(0, deadline - monotonic())))
        finally:
            self.request_deadline = previous_deadline

    def omit_stale_samples(self, metric, results, start, end):
        """Drop grid points whose source scrape is absent or stale; return (kept, omitted).

        PromQL lookback would otherwise hide a scrape outage behind a repeated
        old value, so such a point is never written. Omitting it right away is
        safe: collection only reaches min(end, watermark), and the watermark is
        the oldest lastScrape of the active, healthy KWOK and KSM targets. Every
        target has therefore scraped again after any instant in the window, and
        a scrape that was late or failed before it will never reach Prometheus,
        which does not backfill. Retrying would only stall the cursor.

        Unresolved, ambiguous or invalid scrape origins are still errors.
        `omitted` holds (metric, series key, timestamp); a series left with no
        point is dropped from the batch.
        """
        if not results:
            return results, []
        sources = self.request_metrics(f'timestamp({metric})', start, end)
        observed = {}
        for series in sources:
            labels = tuple(sorted((key, value) for key, value in series['metric'].items() if key != '__name__'))
            for timestamp, source_timestamp in series['values']:
                observed[(labels, round(float(timestamp), 3))] = float(source_timestamp)
        kept, omitted = [], []
        for series in results:
            # Resolve once per series, not once per grid point.
            _, policy = self.source_policy(series['metric'])
            labels = tuple(sorted((key, value) for key, value in series['metric'].items() if key != '__name__'))
            values = []
            for timestamp, value in series['values']:
                source = observed.get((labels, round(float(timestamp), 3)))
                if self.is_stale(policy, float(timestamp), source):
                    omitted.append((metric, tuple(sorted(series['metric'].items())), round(float(timestamp), 3)))
                else:
                    values.append([timestamp, value])
            if values:
                kept.append(dict(series, values=values))
        return kept, omitted

    def _write(self, output_dir, metric, results):
        if not results:
            return
        path = os.path.join(output_dir, f'{metric}.csv')
        labels = sorted({key for result in results for key in result['metric']})
        old_labels = []
        if os.path.exists(path):
            with open(path, newline='', encoding='utf-8') as stream:
                old_labels = next(csv.reader(stream))[3:]
        labels = sorted(set(labels) | set(old_labels))
        header = ['name', 'timestamp', 'value'] + labels
        # Schema grows only when a new label appears. Rewrite old rows by name,
        # never append differently ordered columns under an existing header.
        if old_labels != labels and os.path.exists(path):
            with open(path, newline='', encoding='utf-8') as source, open(path + '.tmp', 'w', newline='', encoding='utf-8') as dest:
                reader = csv.DictReader(source)
                writer = csv.DictWriter(dest, header, restval='')
                writer.writeheader()
                writer.writerows(reader)
            os.replace(path + '.tmp', path)
        exists = os.path.exists(path)
        committed = dict(self._last_written)
        with open(path, 'a', newline='', encoding='utf-8') as stream:
            writer = csv.writer(stream)
            if not exists:
                writer.writerow(header)
            for result in results:
                series = tuple(sorted(result['metric'].items()))
                key = (metric, series)
                for timestamp, value in sorted(result['values'], key=lambda pair: float(pair[0])):
                    if float(timestamp) <= committed.get(key, -math.inf):
                        continue
                    writer.writerow([result['metric'].get('__name__', metric), timestamp, value] +
                                    [result['metric'].get(label, '') for label in labels])
                    committed[key] = float(timestamp)
        self._last_written = committed

    def collect(self, start_time, end_time, output_dir):
        """Commit a batch only after all queries and source checks succeed.

        Points without a valid scrape are omitted, and instants left without a
        required metric are recorded, not retried (see omit_stale_samples).
        Only the missing metric is lost at such an instant; the others,
        including KWOK usage, are written.
        """
        try:
            batches = {metric: self.request_metrics(metric, start_time, end_time) for metric in self.read_metrics()}
            for metric, results in batches.items():
                if not results and metric not in REQUIRED_METRICS | MEMORY_METRICS:
                    self.warnings.add(f'optional metric absent: {metric}')
            omitted = []
            for metric in batches:
                batches[metric], dropped = self.omit_stale_samples(metric, batches[metric], start_time, end_time)
                omitted.extend(dropped)
            cursor = CollectionCursor(start_time, self.step)
            window = cursor.window(end_time, max_points=11000)
            expected = {round(cursor.timestamp(index), 3) for index in range(window[2] + 1)}
            available_by_time = {timestamp: set() for timestamp in expected}
            for metric, results in batches.items():
                for result in results:
                    for timestamp, value in result['values']:
                        timestamp = round(float(timestamp), 3)
                        if timestamp in available_by_time:
                            available_by_time[timestamp].add(metric)
            missing = {timestamp: names for timestamp, available in available_by_time.items()
                       if (names := self.missing_metrics(available))}
            gaps = self.find_sample_gaps(batches)
            os.makedirs(output_dir, exist_ok=True)
            for metric, results in batches.items():
                self._write(output_dir, metric, results)
            # Counted only once the batch is written, so a retry never double counts.
            for key, timestamp in gaps:
                self._gap_points += 1
                self._gap_series.add(key)
                self._gap_instants[timestamp] += 1
            self._count_stale(omitted, missing)
            self.collect_scrape_health(start_time, end_time, output_dir)
        except (CollectionError, KeyError, TypeError, ValueError, OSError) as error:
            self.errors.append(dict(start=start_time, end=end_time, error=str(error)))
            raise CollectionError(f'collection {start_time}..{end_time}: {error}') from error

    def find_sample_gaps(self, batches):
        """Grid points missing inside a KWOK usage series, including across batches.

        A pod's usage series exists for its whole life, so a point missing
        between two present ones means that scrape did not reach Prometheus.
        A series that ends (pod deleted) is not a gap.
        """
        gaps = []
        for metric in sorted(USAGE_METRICS & batches.keys()):
            for result in batches[metric]:
                if result['metric'].get('job') not in self._kwok_jobs:
                    continue
                key = (metric, tuple(sorted(result['metric'].items())))
                previous = self._last_written.get(key)
                times = sorted({float(timestamp) for timestamp, _ in result['values']})
                times = [t for t in times if previous is None or t > previous]
                sequence = ([previous] if previous is not None else []) + times
                for before, after in zip(sequence, sequence[1:]):
                    missing = round((after - before) / self.step) - 1
                    gaps.extend((key, round(before + index * self.step, 3)) for index in range(1, missing + 1))
        return gaps

    def _count_stale(self, omitted, missing):
        """Count a written batch's omissions, skipping instants a previous batch counted."""
        through = self._stale_counted_through
        for metric, key, timestamp in omitted:
            if timestamp <= through:
                continue
            self._stale_points += 1
            self._stale_series.add((metric, key))
            self._stale_instants[timestamp] += 1
            self._stale_by_metric[metric] += 1
        for timestamp, names in missing.items():
            if timestamp <= through:
                continue
            self._missing_instants[timestamp] = names
            self._missing_by_metric.update(names)
        self._stale_counted_through = max([through] + [t for _, _, t in omitted] + list(missing))

    def stale_summary(self, origin_unix=None, speed_factor=1, worst=10):
        """Compact report of grid points omitted for lack of a valid scrape, for run.json.

        `missing_points` counts series points dropped as stale or absent at
        their source; `missing_instants` counts instants left without a
        required metric after that omission. An omitted KWOK usage point is
        also a hole in its series, so it is counted again in sample_gaps.
        """
        def logical(item):
            if origin_unix is not None:
                item['logical'] = round((item['timestamp'] - origin_unix) * speed_factor, 3)
            return item
        instants = set(self._stale_instants) | set(self._missing_instants)
        ranked = sorted(instants, key=lambda t: (-self._stale_instants.get(t, 0),
                                                  -len(self._missing_instants.get(t, ())), t))[:worst]
        return dict(missing_points=self._stale_points, series=len(self._stale_series),
                    instants=len(self._stale_instants),
                    missing_instants=len(self._missing_instants),
                    missing_instants_by_metric=dict(sorted(self._missing_by_metric.items())),
                    by_metric=dict(sorted(self._stale_by_metric.items())),
                    worst=[logical(dict(timestamp=t, points=self._stale_instants.get(t, 0),
                                        missing_metrics=self._missing_instants.get(t, [])))
                           for t in ranked])

    def gap_summary(self, origin_unix=None, speed_factor=1, worst=10):
        """Compact report of missing KWOK usage points for run.json.

        Holes left by stale KWOK usage points omitted at collection are
        counted here too, and also in stale_summary.
        """
        def instant(timestamp, series):
            item = dict(timestamp=timestamp, series=series)
            if origin_unix is not None:
                item['logical'] = round((timestamp - origin_unix) * speed_factor, 3)
            return item
        return dict(missing_points=self._gap_points, series=len(self._gap_series),
                    instants=len(self._gap_instants),
                    worst=[instant(t, n) for t, n in sorted(self._gap_instants.items(),
                                                            key=lambda item: (-item[1], item[0]))[:worst]])

    def collect_scrape_health(self, start_time, end_time, output_dir):
        """Best-effort export of per-node KWOK scrape outcome; never blocks collection."""
        if not self._kwok_jobs:
            return
        selector = '|'.join(re.escape(job) for job in sorted(self._kwok_jobs))
        selector = selector.replace('\\', '\\\\').replace('"', '\\"')
        for name, metric in KWOK_HEALTH_QUERIES.items():
            try:
                results = self.request_metrics(f'{metric}{{job=~"{selector}"}}', start_time, end_time)
            except CollectionError as error:
                # One warning per query; the log keeps each failure.
                self.log(f'[WARN] KWOK scrape health query failed: {error}')
                self.warnings.add(f'KWOK scrape health unavailable for some batches ({name})')
                continue
            self._write(output_dir, name, results)

    def archive(self, output_dir, finalize=None):
        """
        Compresses the CSV files in `output_dir` into `<output_dir>.zip`.

        Meant to run once, after the last collection. Prometheus exports are
        highly repetitive (pod and namespace strings repeat on every row), so
        DEFLATE shrinks them several times over; the default ZIP_STORED would
        not compress at all.
        """
        csv_files = sorted(glob.glob(f"{output_dir}/*.csv"))
        report_path = os.path.join(output_dir, 'run.json')
        if not csv_files and not os.path.isfile(report_path):
            self.log(f"[INFO] No CSV files in {output_dir}; skipping archive.")
            return

        with zipfile.ZipFile(f"{output_dir}.zip", "w",
                             compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            for file in csv_files:
                zf.write(file, arcname=os.path.basename(file))
            if finalize is not None:
                finalize()
            if os.path.isfile(report_path):
                zf.write(report_path, arcname='run.json')

        self.log(f"[INFO] CSV files zipped to {output_dir}.zip")
