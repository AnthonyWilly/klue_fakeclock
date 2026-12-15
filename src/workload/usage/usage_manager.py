from concurrent.futures import TimeoutError as FutureTimeout
import multiprocessing
import queue
import signal
import time
import math
from contextlib import nullcontext
import threading
import json
from types import SimpleNamespace

from kubernetes.client.rest import ApiException
from util.k8s_api.k8s_api import K8SAPI
from util.k8s_objects import pod_usage_annotations
from workload.usage.event_dispatcher import EventDispatcher, FairExecutor
from workload.usage.resource_cache import ResourceCache, is_live_pod, pod_limits
from workload.usage.usage_assignment import UsageAssignmentEngine
from workload.usage.usage_timeline import convert_usage, usage_action_map
from workload.usage.usage_tracking import (APPLIED, CANCELLED, EMPTY, FAILED, TARGET_ABSENT,
                                          ReplayFidelityError)

BASE_API_CONCURRENCY = 4
MAX_API_CONCURRENCY = 32


def usage_api_concurrency(speed_factor):
    """Usage writers for a speed factor.

    Up to 1x the baseline keeps its four writers. Faster replays issue the
    same writes in less real time, so writers grow with the factor up to a
    bound the API server can absorb.
    """
    if speed_factor <= 1:
        return BASE_API_CONCURRENCY
    return min(MAX_API_CONCURRENCY, math.ceil(BASE_API_CONCURRENCY * speed_factor))


def usage_event_workers(speed_factor, setup_concurrency):
    """Usage event workers for a speed factor.

    Up to 1x the baseline keeps the setup concurrency. Each event waits for
    all of its writes, so above 1x fewer event workers than writers would
    leave writers idle; events then grow with the writers.
    """
    if speed_factor <= 1:
        return setup_concurrency
    return max(setup_concurrency, usage_api_concurrency(speed_factor))


def series_stats(step=None, reason=None):
    """Usage series counters published in ``progress.usage.series``.

    ``writes`` and ``steps_written`` count series patches the API server
    accepted and the steps they carried; ``max_steps`` and
    ``max_patch_bytes`` are the largest of them. ``projections`` counts each
    new projection by reason: the first of a workload, a ``topology`` change
    (pods, UIDs or limits) or a ``divergence`` of the real resolution from the
    projected value or mapping. An event is ``covered`` when its step was
    already projected and no pod needed a write. ``early_writes`` counts
    series accepted before the scheduled time of their first step; until that
    time KWOK reports, for those pods, the step key left by an earlier series
    or else the static value, which holds the last step of the trace.
    """
    return dict(enabled=step is not None, step=step, reason=reason, writes=0, steps_written=0,
                max_steps=0, max_patch_bytes=0,
                projections=dict(first=0, topology=0, divergence=0),
                covered_events=0, early_writes=0)


def format_usage(usage):
    """Annotation quantities of one assigned usage.

    Static quantities keep the shared CEL expression free of arithmetic.
    """
    return f'{int(round(usage["cpu"] * 1_000_000))}u', str(int(round(usage["memory"])))


# The event is one of several actions of its workload at the same trace
# step; only the last one decides the usage of that step.
INTERMEDIATE = 'intermediate'


class ParentExited(Exception):
    """The coordinator process ended without stopping its usage process."""


def parent_exited():
    """True when this process is a child and its coordinator is gone.

    ``parent_process`` follows the process that started this one under every
    start method; ``os.getppid`` would name the forkserver instead.
    """
    parent = multiprocessing.parent_process()
    return parent is not None and not parent.is_alive()


class UsageManager(multiprocessing.Process):
    """
    Background process responsible for the usage KWOK reports for emulated pods.

    - Receives set-usage events with real pod-level usage snapshots.
    - Tracks workloads by (namespace, name).
    - Observes emulated pods and deployments through a LIST/WATCH cache.
    - Reconciles when:
        1. a new set-usage event arrives; or
        2. the cache reports a relevant change of a tracked workload.
    - Delegates usage distribution to UsageAssignmentEngine.
    - Applies the returned assignment as usage annotations on each emulated pod,
      read by the single klue-usage-from-annotation ClusterResourceUsage.

    Events and reconciliations of one (namespace, workload) run in FIFO order,
    one at a time; independent workloads run on ``event_workers`` threads. All
    usage annotation patches share one pool of ``api_concurrency`` calls.

    Writes that cannot change the cluster are not issued: a patch whose pod,
    with the same UID, already holds the exact usage this manager wrote, and a
    clear for a pod the cache no longer has in the incarnation this manager
    wrote. Both are counted as skipped.

    Above 1x, with ``usage_timeline`` and ``usage_step``, a replay event
    writes on each pod its usage series from the event's step to the last
    step of the trace (``usage_series``), and KWOK picks the current step by
    its clock. The series of a workload is projected again only when its
    topology changes or the real resolution diverges from the projection;
    otherwise only pods whose written series differs are patched. Events
    without replay timing, such as the setup ones, keep static usage.
    """

    TIME_OUT = 200
    API_CONCURRENCY = BASE_API_CONCURRENCY
    # Connections beyond the writers: cache watches and deployment reads.
    EXTRA_CONNECTIONS = 4
    RECONCILE_INTERVAL_SECONDS = 5
    CACHE_READY_TIMEOUT = 120
    CACHE_HEALTH_TIMEOUT = 30
    CACHE_STOP_TIMEOUT = 5
    # Real time a deployment confirmed by the API may take to reach the cache.
    CACHE_CATCH_UP_TIMEOUT = 10
    # Real time accepted events get to finish after a failure or interruption.
    CANCEL_TIMEOUT = 5
    WRITER_STOP_TIMEOUT = 5
    # Longest real wait for an event before checking that the coordinator lives.
    PARENT_CHECK_INTERVAL = 1

    def __init__(self, queue, reconcile_interval_seconds=RECONCILE_INTERVAL_SECONDS, status_queue=None,
                 event_workers=1, api_concurrency=API_CONCURRENCY, usage_timeline=None, usage_step=None,
                 series_reason=None):
        super().__init__()
        if (usage_timeline is None) != (usage_step is None):
            raise ValueError("a usage timeline needs its step, and a step its timeline")
        if usage_step is not None and (not isinstance(usage_step, int) or usage_step <= 0):
            raise ValueError("usage step must be a positive integer")
        if not math.isfinite(reconcile_interval_seconds) or reconcile_interval_seconds <= 0:
            raise ValueError("reconciliation interval must be positive and finite")
        if event_workers < 1:
            raise ValueError("usage worker needs at least one event worker")
        if api_concurrency < 1:
            raise ValueError("usage worker needs at least one API writer")
        self.queue = queue
        self.event_workers = event_workers
        self.api_concurrency = api_concurrency
        self.status_queue = status_queue
        self.reconcile_interval_seconds = reconcile_interval_seconds

        # (namespace, workload_name) -> {
        #   (namespace, real_pod_name): {"cpu": float, "memory": float}
        # }
        self.last_usage_actions = {}

        # (namespace, workload_name) -> {(namespace, emulated_pod_name), ...}
        self.last_emulated_pods = {}

        # (namespace, workload_name) -> {(namespace, emulated_pod_name), ...}
        # pods whose usage annotations this manager set
        self.managed_pods_by_workload = {}

        # (namespace, pod_name) -> pod UID the usage was last assigned to.
        # Kept across failed writes: a write in flight may have landed.
        self.managed_pod_uids = {}

        # (namespace, pod_name) -> (uid, container, cpu, memory) confirmed by a
        # successful patch. Removed before every write to that pod, so a
        # failed, rejected or interrupted write leaves no record.
        self.written_usage = {}

        # Writes not issued because they could not change the cluster.
        self.skipped = {'patch-usage': 0, 'clear-usage': 0}

        # (namespace, workload_name) -> cache signature committed with the
        # last successful assignment.
        self.last_signatures = {}

        # Usage series: (namespace, workload_name) -> ((timestamp, (action, ...)), ...)
        # as built by usage_timeline.build_usage_timeline; None keeps static usage.
        self.usage_timeline = usage_timeline
        self.usage_step = usage_step
        self.usage_last_step = max((steps[-1][0] for steps in usage_timeline.values() if steps),
                                   default=None) if usage_timeline else None
        self.series = series_stats(usage_step, series_reason)

        # (namespace, workload_name) -> replay timing of its last event, None
        # for an event without one. Kept with last_usage_actions.
        self.last_usage_timing = {}

        # (namespace, workload_name) -> (trace_timestamp, events seen at it)
        self.step_events = {}

        # (namespace, workload_name) -> last projection: signature, start step,
        # per-pod formatted values from start and per-step mapping digests.
        self.projections = {}

        # Wall clock of the KWOK usage expression; replaced in tests.
        self.wall_time = time.time

        # Workloads whose reconciliation failed and must be examined again.
        self.retry_workloads = set()

        # Workloads with a periodic reconciliation queued and not yet started.
        self.queued_reconciliations = set()

        # Guards the containers above. Each workload's entries are only changed
        # by its own serialized task; the lock protects the shared containers.
        self.state_lock = threading.RLock()
        self.resource_cache = None
        self.api_stats = {}
        self.api_lock = None
        self.usage_executor = None
        self.dispatcher = None
        # Set once the coordinator is gone: nobody reads the status queue.
        self.orphaned = False
        # Completion deadline of the event running on the current thread.
        self.event_scope = threading.local()

    # Thread synchronization state belongs to one process. Start methods that
    # pickle the process (forkserver, the Linux default since Python 3.14, and
    # spawn) send it without that state and the child creates its own.
    _PROCESS_LOCAL_STATE = ('state_lock', 'event_scope')

    def __getstate__(self):
        state = self.__dict__.copy()
        for name in self._PROCESS_LOCAL_STATE:
            state.pop(name, None)
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self.state_lock = threading.RLock()
        self.event_scope = threading.local()

    def log(self, message):
        print(f"[USAGE MANAGER] {message}", flush=True)

    def run(self):
        """
        Main execution loop.

        Process every event and reconcile on monotonic periodic deadlines,
        including when the queue remains continuously occupied.

        Ctrl-C and a terminal hangup reach the whole process group; only the
        coordinator stops this process, through STOP, terminate or kill.
        """
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        try:
            self.k8s_api = K8SAPI(timeout=self.TIME_OUT,
                                  pool_size=self.api_concurrency + self.EXTRA_CONNECTIONS)
            self.assignment_engine = UsageAssignmentEngine()
            self.api_lock = threading.Lock()
            self.resource_cache = ResourceCache(
                self.k8s_api.v1.list_pod_for_all_namespaces,
                self.k8s_api.apps_v1.list_deployment_for_all_namespaces,
                call=self.api_call, on_update=self.emit_cache)
            try:
                # Events wait in the queue until the cache can answer them.
                self.resource_cache.start().wait_ready(self.CACHE_READY_TIMEOUT)
                # One bounded writer for every task; tasks wait for their own writes.
                self.usage_executor = FairExecutor(self.api_concurrency)
                try:
                    self.process_events()
                finally:
                    if not self.usage_executor.shutdown(self.WRITER_STOP_TIMEOUT):
                        self.log("[WARN] usage writers did not stop in time")
            finally:
                if not self.resource_cache.stop(self.CACHE_STOP_TIMEOUT):
                    self.log("[WARN] resource cache threads did not stop in time")
        except ParentExited:
            self.log("[WARN] coordinator exited; stopping without further writes")
        except BaseException as error:
            self.emit(kind='fatal', message=str(error))
            raise

    def api_call(self, action, function, **kwargs):
        """Bound requests in real time and expose activity while draining backlog."""
        started = time.monotonic()
        failed = False
        try:
            timeout = self.TIME_OUT
            deadline = getattr(self.event_scope, 'deadline', None)
            if deadline is not None:
                monotonic = getattr(self.event_scope, 'monotonic', None) or time.monotonic
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise ReplayFidelityError('usage deadline expired before API call')
                timeout = min(timeout, remaining)
            return function(_request_timeout=timeout, **kwargs)
        except Exception:
            failed = True
            raise
        finally:
            duration = time.monotonic() - started
            with self.api_lock or nullcontext():
                stats = self.api_stats.setdefault(action, dict(calls=0, failures=0, total_real=0, max_real=0))
                stats['calls'] += 1
                stats['failures'] += int(failed)
                stats['total_real'] += duration
                stats['max_real'] = max(stats['max_real'], duration)
                self.emit(kind='activity', action=action, stats=dict(stats))

    def emit(self, **message):
        if self.status_queue is not None and not self.orphaned:
            self.status_queue.put(message)

    def emit_cache(self, stats=None):
        if self.resource_cache is not None:
            self.emit(kind='cache', stats=stats or self.resource_cache.stats())

    def count_skipped(self, action, count):
        if not count:
            return
        with self.state_lock:
            self.skipped[action] += count
            stats = dict(self.skipped)
        self.emit(kind='skipped', stats=stats)

    def emit_concurrency(self):
        dispatcher, writer = self.dispatcher, self.usage_executor
        stats = dict(event_workers=self.event_workers, mutation_workers=self.api_concurrency)
        if dispatcher is not None:
            events = dispatcher.stats()
            stats.update(max_active_events=events['max_active'], buffered_events=events['buffered'],
                         max_buffered_events=events['max_buffered'],
                         cancelled_events=events['cancelled'])
        if writer is not None:
            stats['max_active_mutations'] = writer.stats()['max_running']
        self.emit(kind='concurrency', stats=stats)

    def process_events(self, monotonic=None):
        """Receive events and keep the periodic grid while workers process them.

        Events of one workload keep FIFO order with each other and with its
        periodic reconciliations; independent workloads run concurrently. A
        busy queue cannot starve reconciliation. STOP ends admission; it is
        confirmed only after every accepted event reached its terminal outcome.
        On failure or interruption, events without an outcome are reported
        cancelled within ``CANCEL_TIMEOUT`` real seconds.
        """
        monotonic = monotonic or time.monotonic
        self.dispatcher = EventDispatcher(self.event_workers)
        try:
            self._receive(monotonic)
        except BaseException:
            if not self.dispatcher.cancel(self.CANCEL_TIMEOUT):
                self.log("[WARN] usage event threads did not stop in time")
            self.emit_concurrency()
            raise
        finally:
            self.dispatcher = None

    def _receive(self, monotonic):
        dispatcher = self.dispatcher
        deadline = monotonic() + self.reconcile_interval_seconds
        while True:
            if parent_exited():
                self.abandon()
            dispatcher.check()
            now = monotonic()
            if now >= deadline:
                try:
                    self.reconcile_tracked_workloads()
                except Exception as error:
                    self.emit(kind='error', message=str(error), action='periodic-reconciliation')
                self.emit_concurrency()
                # Skip expired ticks, never shift the periodic grid to event arrival.
                now = monotonic()
                deadline += (int((now - deadline) // self.reconcile_interval_seconds) + 1) * self.reconcile_interval_seconds
            try:
                event = self.queue.get(timeout=min(self.PARENT_CHECK_INTERVAL,
                                                   max(0, deadline - monotonic())))
            except queue.Empty:
                continue
            if event == "STOP":
                self.log("Stopping UsageManager")
                # The parent bounds a stalled stop; the worker never drops accepted work.
                while not dispatcher.wait_idle(1):
                    dispatcher.check()
                dispatcher.check()
                if not dispatcher.close(self.CANCEL_TIMEOUT):
                    raise RuntimeError("usage event threads did not stop after their work finished")
                self.emit_concurrency()
                self.emit_cache()
                self.emit(kind='stopped')
                break
            self.submit_event(event, monotonic)

    def abandon(self):
        """Stop admitting events and stop reporting to a coordinator that is gone."""
        self.orphaned = True
        # Unread status messages must not hold this process at exit.
        cancel = getattr(self.status_queue, 'cancel_join_thread', None)
        if cancel is not None:
            cancel()
        raise ParentExited('coordinator process exited')

    def submit_event(self, event, monotonic):
        key = (event.get('namespace'), event.get('name'))
        self.dispatcher.submit(
            key, lambda claim: self.process_event(event, monotonic, claim),
            on_cancel=lambda: self.cancel_event(event, monotonic))

    @staticmethod
    def event_context(event):
        timing = event.get('replay_timing') or {}
        return dict(event_id=event.get('event_id'), namespace=event.get('namespace'),
                    resource=event.get('name'), trace_timestamp=timing.get('trace_timestamp'))

    def cancel_event(self, event, monotonic):
        """Terminal outcome of an event abandoned before it reported one."""
        self.emit(kind='ack', outcome=CANCELLED, completed=False, finished_monotonic=monotonic(),
                  message='usage event cancelled before completion', **self.event_context(event))

    def process_event(self, event, monotonic, claim=None):
        """Emit one start and exactly one terminal outcome for an accepted event.

        ``lag_real`` keeps its meaning: delay until the worker started the
        event. Completion lag is derived from ``finished_monotonic``. When
        ``claim`` is given, the outcome is reported only if this call wins it;
        an event already reported cancelled never reports another outcome.
        """
        timing = event.get('replay_timing') or {}
        started = monotonic()
        lag = max(0, started - timing.get('scheduled_monotonic', started))
        context = self.event_context(event)
        self.emit(kind='started', event_id=context['event_id'], started_monotonic=started)
        def acknowledge(outcome, **fields):
            finished = monotonic()
            if claim is None or claim():
                self.emit(kind='ack', outcome=outcome, completed=outcome not in (FAILED, CANCELLED),
                          started_monotonic=started, finished_monotonic=finished, **fields, **context)
        try:
            outcome = self.handle_set_usage_event(event)
        except ReplayFidelityError as error:
            acknowledge(FAILED, message=str(error), fidelity=True)
        except Exception as error:
            acknowledge(FAILED, message=str(error))
        except BaseException:
            acknowledge(CANCELLED, message='usage event cancelled')
            raise
        else:
            acknowledge(outcome, lag_real=lag, lag_logical=lag * timing.get('speed_factor', 1))
        self.log(f'Usage reconciliation lag_real={lag}: {context}')

    # --------------------------------------------------
    # Event handling
    # --------------------------------------------------

    def handle_set_usage_event(self, event, monotonic=time.monotonic):
        """
        Store the latest set-usage event for a workload and reconcile that workload.
        Return the reconciliation outcome.

        An event of the coordinated replay carries the topology its workload
        is expected to show. Differences are warnings; usage is reconciled
        against the observed topology, without a logical completion cutoff.
        """

        namespace = event["namespace"]
        name = event["name"]
        workload_key = (namespace, name)

        usage_action = {}
        for pod_name, usage in event.get("pods").items():
            cpu, memory = convert_usage(usage)
            usage_action[(namespace, pod_name)] = {"cpu": cpu, "memory": memory}

        timing = event.get('replay_timing') or None
        # Recorded when the event starts: later events of this workload are
        # still queued behind it and cannot replace the usage it applies.
        with self.state_lock:
            self.last_usage_actions[workload_key] = usage_action
            self.last_usage_timing[workload_key] = timing
            if timing is not None:
                timestamp = timing.get('trace_timestamp')
                previous = self.step_events.get(workload_key)
                seen = previous[1] + 1 if previous is not None and previous[0] == timestamp else 1
                self.step_events[workload_key] = (timestamp, seen)
            else:
                self.step_events.pop(workload_key, None)

        expected = event.get('expected_topology')
        # Set by apply_series on this thread when the event needs no write.
        self.event_scope.covered = False
        try:
            outcome = self.reconcile_event(workload_key, expected, event)
        except Exception:
            # Periodic reconciliation retries a workload whose event failed.
            with self.state_lock:
                self.retry_workloads.add(workload_key)
            raise
        finally:
            covered, self.event_scope.covered = self.event_scope.covered, False
        if covered:
            with self.state_lock:
                self.series['covered_events'] += 1
            self.emit_series()
        return outcome

    def reconcile_event(self, workload_key, expected, event):
        """Reconcile an event's workload against the topology it expects, if any."""
        namespace, name = workload_key
        if expected is None:
            return self.reconcile_workload(workload_key=workload_key)
        view = self.await_topology(workload_key, expected)
        state = self.topology_state(view, expected)
        if state != 'ready':
            self.emit(kind='fidelity-warning',
                      message=f'{namespace}/{name}: observed topology differs from trace ({state})',
                      **self.event_context(event))
        if view.deployment_uid is None and not view.keys:
            self.cleanup_workload(workload_key)
            return TARGET_ABSENT
        return self.reconcile_workload(workload_key, view.keys, view.pods, view.signature)

    # --------------------------------------------------
    # Reconciliation
    # --------------------------------------------------

    def reconcile_tracked_workloads(self):
        """
        Reapply tracked workloads whose observed topology changed.

        Only workloads marked by the cache, or whose previous reconciliation
        failed, are examined; no request is issued for unchanged workloads.
        With a dispatcher, each one is queued behind the events of its workload;
        a workload with a reconciliation still queued is not queued again,
        because that one will read the cache when it starts.
        """

        if self.resource_cache is None:
            return
        self.emit_cache()
        with self.state_lock:
            changed = self.resource_cache.take_dirty() | self.retry_workloads
            self.retry_workloads = set()
            keys = [key for key in self.last_usage_actions if key in changed]
        dispatcher = self.dispatcher
        for workload_key in keys:
            if dispatcher is None:
                self.reconcile_tracked_workload(workload_key)
                continue
            with self.state_lock:
                if workload_key in self.queued_reconciliations:
                    continue
                self.queued_reconciliations.add(workload_key)
            dispatcher.submit(workload_key, lambda claim, key=workload_key: self.reconcile_tracked_workload(key))

    def reconcile_tracked_workload(self, workload_key):
        """Periodic reconciliation of one workload; failures are retried later."""
        with self.state_lock:
            self.queued_reconciliations.discard(workload_key)
            if workload_key not in self.last_usage_actions:
                return
        # A failure for one workload must not starve later workloads.
        try:
            view = self.observe_workload(workload_key)
            if view is None:
                self.cleanup_workload(workload_key)
                return
            with self.state_lock:
                if self.last_signatures.get(workload_key) == view.signature:
                    return
            self.reconcile_workload(workload_key, view.keys, view.pods, view.signature)
        except Exception as error:
            with self.state_lock:
                self.retry_workloads.add(workload_key)
            self.emit(kind='error', message=str(error), action='periodic-reconciliation',
                      namespace=workload_key[0], resource=workload_key[1])

    @staticmethod
    def topology_state(view, expected):
        """Compare a cached view with the topology a confirmed mutation returned."""
        if not expected.get('present'):
            return 'ready' if view.deployment_uid is None else 'unexpected'
        if view.deployment_uid is None:
            return 'missing'
        if expected.get('uid') is not None and view.deployment_uid != expected['uid']:
            return 'uid-mismatch'
        generation = expected.get('generation')
        if generation is not None and (view.deployment_generation or 0) < generation:
            return 'converging'
        replicas = expected.get('replicas')
        if replicas is None:
            replicas = getattr(view, 'deployment_replicas', None)
        if replicas is not None and len(view.keys) != replicas:
            return 'converging'
        return 'ready'

    def await_topology(self, workload_key, expected):
        """Observe topology, allowing a bounded catch-up without judging fidelity.

        Expected changes may need time to reach the cache. If they still differ,
        the caller records a warning and uses the observed state. Unexpected
        existing workloads (for example native coredns) do not stall the queue.
        Cache-health errors remain operational failures.
        """
        cache = self.resource_cache
        view = cache.snapshot(workload_key, self.CACHE_HEALTH_TIMEOUT)
        if expected.get('present') and self.topology_state(view, expected) != 'ready':
            cache.wait_for(lambda read: self.topology_state(read(workload_key), expected) == 'ready',
                           self.CACHE_CATCH_UP_TIMEOUT)
            view = cache.snapshot(workload_key, self.CACHE_HEALTH_TIMEOUT)
        return view

    def observe_workload(self, workload_key):
        """Cached view of a workload, or None when its deployment is gone.

        Absence is decided by the cache only after one authoritative read
        confirmed it; later observations of that deployment invalidate the
        confirmation. A deployment that exists but has not reached the cache
        yet is awaited for a bounded time instead of being reported absent.
        """

        cache = self.resource_cache
        view = cache.snapshot(workload_key, self.CACHE_HEALTH_TIMEOUT)
        if view.keys or view.deployment_uid is not None:
            return view
        if view.absence_confirmed:
            return None
        namespace, name = workload_key
        if not self.deployment_exists(namespace, name):
            cache.confirm_absent(view)
            return None
        if not cache.wait_for(lambda read: read(workload_key).deployment_uid is not None,
                              self.CACHE_CATCH_UP_TIMEOUT):
            raise RuntimeError(f"Resource cache did not observe deployment {namespace}/{name}")
        return cache.snapshot(workload_key, self.CACHE_HEALTH_TIMEOUT)

    def reconcile_workload(self, workload_key, emulated_pods=None, emulated_pods_objects=None,
                           signature=None):
        """
        Reconcile one workload by asking UsageAssignmentEngine for the final
        pod-level assignment and applying it to the cluster.

        Return APPLIED only after every mutation succeeded, EMPTY when the
        workload exists but has no emulated pod to receive usage, and
        TARGET_ABSENT when the deployment is gone. Removing the usage of a
        missing workload is cleanup, never an application. Errors raise.

        With a usage series, an action followed by another of the same
        workload at the same step only advances the assignment state; the
        last action of the step writes the series.
        """

        namespace, name = workload_key

        with self.state_lock:
            last_usage_action = self.last_usage_actions.get(workload_key)

        if emulated_pods is None:
            view = self.observe_workload(workload_key)
            if view is None:
                self.cleanup_workload(workload_key)
                return TARGET_ABSENT
            emulated_pods, emulated_pods_objects, signature = view.keys, view.pods, view.signature

        emulated_pods_limit = self.get_pod_limits_map(emulated_pods_objects)

        self.log(
            f"[INFO] Reconciling {namespace}/{name}. "
            f"Real pods: {len(last_usage_action)}. "
            f"Emulated pods: {len(emulated_pods)}."
        )

        assignment = self.assignment_engine.resolve(
            workload_key=workload_key,
            real_pods_usage=last_usage_action,
            emulated_pods_limit=emulated_pods_limit,
            emulated_pods=emulated_pods,
        )

        target = self.series_target(workload_key)
        if target == INTERMEDIATE:
            return APPLIED if assignment else EMPTY
        pod_uids = self.pod_uids(emulated_pods_objects)
        if target is None:
            self.apply_assignment(workload_key, assignment, pod_uids)
        else:
            if signature is None:
                signature = self.pods_signature(emulated_pods_objects)
            self.apply_series(workload_key, assignment, pod_uids, target, signature,
                              emulated_pods_limit, emulated_pods)
        # Commit the observed topology only after every mutation succeeded.
        with self.state_lock:
            self.last_emulated_pods[workload_key] = emulated_pods
            if signature is not None:
                self.last_signatures[workload_key] = signature
        return APPLIED if assignment else EMPTY

    # --------------------------------------------------
    # Apply assignment
    # --------------------------------------------------

    @staticmethod
    def pod_uids(pods):
        if pods is None:
            return {}
        return {(pod.metadata.namespace, pod.metadata.name): getattr(pod.metadata, 'uid', None)
                for pod in pods.items}

    def apply_assignment(self, workload_key, assignment, pod_uids=None):
        """
        Apply usage assignment to KWOK.

        ``pod_uids`` identifies the observed incarnation of each target pod. A
        pod is only skipped when that incarnation already holds the exact
        usage according to this manager's own confirmed writes; annotations
        seen in the cache may lag behind those writes and are never trusted.
        """

        namespace, workload_name = workload_key
        pod_uids = pod_uids or {}

        desired_pods = set()
        pending = []
        skipped = 0

        for pod_key, usage in assignment.items():
            pod_namespace, pod_name = pod_key

            cpu, memory = format_usage(usage)

            desired_pods.add(pod_key)
            uid = pod_uids.get(pod_key)
            record = (uid, workload_name, cpu, memory) if uid is not None else None
            with self.state_lock:
                if uid is None:
                    self.managed_pod_uids.pop(pod_key, None)
                else:
                    self.managed_pod_uids[pod_key] = uid
                if record is not None and self.written_usage.get(pod_key) == record:
                    skipped += 1
                    continue
            body = pod_usage_annotations.usage_patch(container=workload_name, cpu=cpu, memory=memory)

            self.log(
                f"[INFO] Applying usage for {pod_namespace}/{pod_name}: "
                f"cpu={cpu}, memory={memory}"
            )
            pending.append((pod_key, body, record))

        self.count_skipped('patch-usage', skipped)
        self.run_mutations(workload_key, [(self.write_usage, key, body, record)
                                          for key, body, record in pending])

        self.clear_stale_usage(workload_key, desired_pods)
        with self.state_lock:
            self.managed_pods_by_workload[workload_key] = desired_pods

    # --------------------------------------------------
    # Usage series
    # --------------------------------------------------

    def series_target(self, workload_key):
        """Series parameters for the last event of a workload.

        Return None for static usage (no timeline, an event without replay
        timing or a step outside the timeline), INTERMEDIATE while later
        actions of the workload at the same step are still due, or
        ``(step timestamp, origin_unix, speed_factor)``.

        The last action of a step is recognized by counting the events of
        that step against the timeline. If one of them never reaches this
        process (a failed delivery or a cancellation), the step stays
        intermediate and its series is not written; the workload's next step
        writes again.
        """
        if self.usage_timeline is None:
            return None
        with self.state_lock:
            timing = self.last_usage_timing.get(workload_key)
            seen = self.step_events.get(workload_key)
        if not timing or seen is None:
            return None
        timestamp = timing.get('trace_timestamp')
        actions = self.timeline_actions(workload_key, timestamp)
        if actions is None:
            return None
        if seen[1] < len(actions):
            return INTERMEDIATE
        return int(timestamp), timing['origin_unix'], timing['speed_factor']

    def timeline_actions(self, workload_key, timestamp):
        """Actions of a workload at one step of the timeline, or None."""
        steps = self.usage_timeline.get(workload_key) or ()
        low, high = 0, len(steps)
        while low < high:
            middle = (low + high) // 2
            if steps[middle][0] < timestamp:
                low = middle + 1
            else:
                high = middle
        if low < len(steps) and steps[low][0] == timestamp:
            return steps[low][1]
        return None

    @staticmethod
    def pods_signature(pods):
        """Topology signature of live pods when no cached view supplied one."""
        items = pods.items if pods is not None else []
        return None, frozenset(
            (pod.metadata.namespace, pod.metadata.name, getattr(pod.metadata, 'uid', None),
             tuple(sorted(pod_limits(pod).items())))
            for pod in items if is_live_pod(pod))

    def project_series(self, workload_key, start, emulated_pods_limit, emulated_pods, signature):
        """Project a workload from ``start`` and format its per-pod series."""
        namespace = workload_key[0]
        actions_by_step = {
            timestamp: [usage_action_map(namespace, action) for action in actions]
            for timestamp, actions in self.usage_timeline.get(workload_key) or ()
            if timestamp > start
        }
        series, digests = self.assignment_engine.project(
            workload_key, start, self.usage_step, max(start, self.usage_last_step), actions_by_step,
            emulated_pods_limit, emulated_pods)
        values = {pod: tuple(format_usage(dict(cpu=cpu, memory=memory)) for _, cpu, memory in steps)
                  for pod, steps in series.items()}
        return SimpleNamespace(signature=signature, start=start, values=values, digests=digests)

    def projection_reason(self, workload_key, stored, start, assignment, signature):
        """Why the workload must be projected again from ``start``, or None."""
        if stored is None:
            return 'first'
        if stored.signature != signature:
            return 'topology'
        index, remainder = divmod(start - stored.start, self.usage_step)
        if remainder or index < 0 or index >= len(stored.digests):
            return 'divergence'
        # A projected pod missing from an assignment holds zero there.
        zero = format_usage(dict(cpu=0, memory=0))
        real = {pod: format_usage(usage) for pod, usage in assignment.items()}
        projected = {pod: values[index] for pod, values in stored.values.items()}
        real.update({pod: zero for pod in projected if pod not in real})
        if real != projected or stored.digests[index] != self.assignment_engine.mapping_digest(workload_key):
            return 'divergence'
        return None

    def apply_series(self, workload_key, assignment, pod_uids, target, signature, emulated_pods_limit,
                     emulated_pods):
        """Write the usage series of a workload from step ``target[0]``.

        ``assignment`` is the real resolution of that step. The stored
        projection is reused while the topology signature is the same and
        the real value and mapping match the projected ones; otherwise the
        workload is projected again from this step. A pod is skipped when
        this manager's confirmed write, for the same UID, container, origin
        and factor, already holds the series from this step on. Pod
        accounting and stale clears follow ``apply_assignment``.
        """
        start, origin, factor = target
        workload_name = workload_key[1]
        with self.state_lock:
            stored = self.projections.get(workload_key)
        reason = self.projection_reason(workload_key, stored, start, assignment, signature)
        if reason is not None:
            stored = self.project_series(workload_key, start, emulated_pods_limit, emulated_pods, signature)
            with self.state_lock:
                self.projections[workload_key] = stored
                self.series['projections'][reason] += 1
        index = (start - stored.start) // self.usage_step
        scheduled_unix = origin + start / factor

        desired_pods = set()
        pending = []
        skipped = 0
        for pod_key in sorted(stored.values):
            values = stored.values[pod_key][index:]
            desired_pods.add(pod_key)
            uid = pod_uids.get(pod_key)
            record = (uid, workload_name, origin, factor, start, values) if uid is not None else None
            with self.state_lock:
                if uid is None:
                    self.managed_pod_uids.pop(pod_key, None)
                else:
                    self.managed_pod_uids[pod_key] = uid
                if record is not None and self.series_written(pod_key, record):
                    skipped += 1
                    continue
            series = {start + offset * self.usage_step: value for offset, value in enumerate(values)}
            body = pod_usage_annotations.series_patch(container=workload_name, origin=origin, factor=factor,
                                                      step=self.usage_step, series=series)
            size = len(json.dumps(body, separators=(',', ':')))
            pending.append((pod_key, body, record, scheduled_unix, len(values), size))

        self.count_skipped('patch-usage', skipped)
        try:
            self.run_mutations(workload_key, [(self.write_series, *call) for call in pending])
        finally:
            if pending or reason is not None:
                self.emit_series()
        self.event_scope.covered = reason is None and not pending

        self.clear_stale_usage(workload_key, desired_pods)
        with self.state_lock:
            self.managed_pods_by_workload[workload_key] = desired_pods

    def series_written(self, pod_key, record):
        """True when the confirmed write of a pod holds ``record``'s series from its start."""
        written = self.written_usage.get(pod_key)
        if written is None or len(written) != 6 or written[:4] != record[:4]:
            return False
        offset, remainder = divmod(record[4] - written[4], self.usage_step)
        return not remainder and offset >= 0 and written[5][offset:] == record[5]

    def write_series(self, pod_key, body, record, scheduled_unix, steps, size):
        """Write one usage series and count it once accepted."""
        if not self.write_usage(pod_key, body, record):
            return
        early = self.wall_time() < scheduled_unix
        with self.state_lock:
            series = self.series
            series['writes'] += 1
            series['steps_written'] += steps
            series['max_steps'] = max(series['max_steps'], steps)
            series['max_patch_bytes'] = max(series['max_patch_bytes'], size)
            series['early_writes'] += int(early)

    def emit_series(self):
        with self.state_lock:
            stats = dict(self.series, projections=dict(self.series['projections']))
        self.emit(kind='series', stats=stats)

    def run_mutations(self, workload_key, calls):
        """Run usage mutations on the shared bounded writer and wait for all of them.

        The first failure is raised only after every call finished, so no write
        of this workload is still in flight when its outcome is reported.
        """
        if self.usage_executor is None:
            for function, *args in calls:
                function(*args)
            return
        deadline = getattr(self.event_scope, 'deadline', None)
        monotonic = getattr(self.event_scope, 'monotonic', None) or time.monotonic
        futures = [self.usage_executor.submit(self.run_mutation, function, args, deadline, monotonic,
                                              group=workload_key)
                   for function, *args in calls]
        failure = None
        for future in futures:
            try:
                if deadline is None:
                    future.result()
                else:
                    future.result(timeout=max(0, deadline - monotonic()))
            except FutureTimeout:
                # Issue no further write for an expired event; calls already
                # running finish within their real API timeout.
                for pending in futures:
                    pending.cancel()
                for pending in futures:
                    if not pending.cancelled():
                        pending.exception()
                raise ReplayFidelityError(
                    f'{workload_key[0]}/{workload_key[1]}: usage writes did not finish before the usage deadline')
            except Exception as error:
                failure = failure or error
        if failure is not None:
            raise failure

    def run_mutation(self, function, args, deadline, monotonic):
        """Carry the event budget into its writer thread without leaking it."""
        previous = (getattr(self.event_scope, 'deadline', None),
                    getattr(self.event_scope, 'monotonic', None))
        self.event_scope.deadline, self.event_scope.monotonic = deadline, monotonic
        try:
            return function(*args)
        finally:
            self.event_scope.deadline, self.event_scope.monotonic = previous

    # --------------------------------------------------
    # K8s API calls
    # --------------------------------------------------

    @staticmethod
    def discard_response(response):
        """Return the connection of an undeserialized response to its pool."""
        drain = getattr(response, 'drain_conn', None)
        release = getattr(response, 'release_conn', None)
        try:
            if drain is not None:
                drain()
        finally:
            if release is not None:
                release()

    def write_usage(self, pod_key, body, record):
        """Patch one pod and remember ``record`` only once the patch was accepted.

        The previous record is dropped before the write, so a rejected,
        failed or interrupted write never leaves a record behind. Return True
        when the API server accepted the patch.
        """
        with self.state_lock:
            self.written_usage.pop(pod_key, None)
        accepted = self.apply_usage(pod_key, body)
        if accepted and record is not None:
            with self.state_lock:
                self.written_usage[pod_key] = record
        return accepted

    def apply_usage(self, pod_key, body):
        """
        Patch the usage annotations of one emulated pod. Return True when the
        API server accepted the patch.

        A pod deleted after the cache observed it needs no usage; the cache
        reports the deletion and the workload is reconciled again.
        """

        namespace, name = pod_key
        try:
            response = self.api_call('patch-usage', self.k8s_api.patch_namespaced_pod,
                name=name,
                namespace=namespace,
                body=body,
                _preload_content=False,
            )
            self.discard_response(response)
            return True
        except ReplayFidelityError:
            raise
        except ApiException as e:
            if e.status != 404:
                raise RuntimeError(f"Failed to apply usage for pod {namespace}/{name}: {e}") from e
            return False
        except Exception as e:
            raise RuntimeError(f"Failed to apply usage for pod {namespace}/{name}: {e}") from e

    def clear_usage(self, pod_key):
        """
        Remove the usage annotations of one pod; a deleted pod has none left.
        """

        namespace, name = pod_key
        with self.state_lock:
            self.written_usage.pop(pod_key, None)
        try:
            response = self.api_call('clear-usage', self.k8s_api.patch_namespaced_pod,
                name=name,
                namespace=namespace,
                body=pod_usage_annotations.clear_patch(),
                _preload_content=False,
            )
            self.discard_response(response)
            self.log(f"[INFO] Cleared usage for {namespace}/{name}")
        except ApiException as e:
            if e.status != 404:
                raise

    def deployment_exists(self, namespace, name):
        """Authoritative read used only to confirm a deployment absent from the cache."""
        try:
            self.api_call('read-deployment', self.k8s_api.read_namespaced_deployment,
                namespace=namespace,
                name=name,
            )
            return True

        except ApiException as e:
            if e.status == 404:
                return False
            
            raise

    # --------------------------------------------------
    # Get emulated pod's useful information
    # --------------------------------------------------

    def is_live_pod(self, pod):
        return is_live_pod(pod)

    def list_alive_pod_keys(self, pods):
        return {(pod.metadata.namespace, pod.metadata.name) for pod in pods.items if is_live_pod(pod)}

    def get_pod_limits_map(self, pods):
        """
        Return current resource limits for the pods of a workload.
        """

        return {(pod.metadata.namespace, pod.metadata.name): pod_limits(pod)
                for pod in pods.items if is_live_pod(pod)}

    # --------------------------------------------------
    # Clean-up
    # --------------------------------------------------

    def pods_to_clear(self, pod_keys):
        """Pods that may still carry usage written by this manager.

        A pod the cache no longer has, or has only as another incarnation than
        the one usage was assigned to, has no annotation of ours left. Presence
        is read from the raw cache, so a terminating pod is still cleared.
        Without a cache every pod is cleared; without a known UID, any pod
        still present under that name is.
        """
        cache = self.resource_cache
        result = []
        for key in sorted(pod_keys):
            with self.state_lock:
                uid = self.managed_pod_uids.pop(key, None)
                self.written_usage.pop(key, None)
            if cache is not None:
                current = cache.pod_uid(key)
                if current is None or (uid is not None and current != uid):
                    continue
            result.append(key)
        self.count_skipped('clear-usage', len(pod_keys) - len(result))
        return result

    def clear_stale_usage(self, workload_key, desired_pods):
        """
        Clear the usage of pods previously managed for this workload that no
        longer receive usage after a pod-set change.
        """

        with self.state_lock:
            previous_pods = self.managed_pods_by_workload.get(workload_key, set())
        stale_pods = previous_pods - desired_pods

        self.run_mutations(workload_key, [(self.clear_usage, key) for key in self.pods_to_clear(stale_pods)])


    def cleanup_workload(self, workload_key):
        """
        Remove all related state and usage annotations for a workload.
        """
        with self.state_lock:
            managed = self.managed_pods_by_workload.get(workload_key, set())
        self.run_mutations(workload_key, [(self.clear_usage, key) for key in self.pods_to_clear(managed)])

        with self.state_lock:
            self.last_usage_actions.pop(workload_key, None)
            self.last_emulated_pods.pop(workload_key, None)
            self.last_signatures.pop(workload_key, None)
            self.retry_workloads.discard(workload_key)
            self.managed_pods_by_workload.pop(workload_key, None)
            self.last_usage_timing.pop(workload_key, None)
            self.step_events.pop(workload_key, None)
            self.projections.pop(workload_key, None)
        self.assignment_engine.cleanup_workload(workload_key)
