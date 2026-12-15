# Evaluating accelerated replay

`--speed-factor F` defaults to 1. It scales deadlines and logical sampling
intervals, with one common origin after preparation. Infrastructure and workload
may be static or dynamic. Acceleration with HPA or Karpenter is rejected before
cluster setup; those modes remain available at 1×. Late events continue in order
with the requested factor and produce lag diagnostics. Preparation, readiness,
HTTP and cleanup timeouts use real seconds. Total execution time is not expected
to improve proportionally to F.

The KWOK tracer creates workloads observed in a single sample, including during
initial setup. It schedules their deletion one logical sample later when that
sample is within the trace window; otherwise teardown removes them. Such
workloads remain part of the initial placement coverage check. Nodes observed in
one sample follow the same lifecycle and remain in the initial allocation.
When a pod's CPU metadata is absent, the tracer preserves its node from resource
metrics and recovers the instance type only from an unambiguous type for that
node in the trace. It does not invent a destination or choose a conflicting type.

The initial Go scheduler loads the current context using the standard client-go
rules: merge files listed in `KUBECONFIG` when set, otherwise load
`~/.kube/config`. The environment variable does not need to be set for a local
cluster configured through the default kubeconfig.

The usage worker keeps FIFO order per workload, not globally. Events of one
`(namespace, workload)` and its periodic reconciliations run one at a time in
arrival order; independent workloads run on `min(8, ceil(F))` event workers
(one at 1×, two at 2×), served round-robin so a long backlog of one workload
does not delay the others. An event's usage replaces the workload's previous
usage only when the event starts. Usage reaches KWOK as annotations on each
emulated pod (`klue.io/usage-container`, `klue.io/usage-cpu`,
`klue.io/usage-memory`), read by the single `klue-usage-from-annotation`
ClusterResourceUsage. KWOK lists and converts every ClusterResourceUsage on
each usage lookup, so one object per pod made every scrape quadratic in the
number of pods. All usage annotation patches and clears, including cleanup and
periodic reconciliation, share one limit of four
concurrent calls, also served round-robin per workload; every write of an event
must finish before the event is acknowledged. A periodic reconciliation still
queued for a workload is not queued again.

At most 1024 usage events are admitted and not yet terminal, counting the
transport queue, the worker buffer and execution. A producer at the limit waits,
interruptibly and without holding the lock used to consume acknowledgements,
until any terminal acknowledgement releases capacity; worker failure or 230 real
seconds without worker progress fail the wait. STOP ends admission and is
confirmed only after every accepted event reached its outcome. On failure or
interruption, events without an outcome are reported `cancelled` within five
real seconds, including an event whose call hangs; such an event never reports
another outcome later. `progress.usage.concurrency` records the requested event
and write workers and the maximum observed, and `progress.usage.admission` the
limit and producer waits.
Initial usage is drained before the common replay origin. After replay, queued
events are acknowledged before the observable tail, while the worker continues
periodic reconciliation until the tail ends. Healthy backlog and normal shutdown
may exceed 30 real seconds: API completions and acknowledgements reset a 230-second
inactivity deadline. Failure/interruption cleanup keeps its bounded stop and kill
deadlines. No event is coalesced or discarded. `run.json` usage progress includes
API operation counts, failures, total/max real duration and pod-write concurrency;
these diagnostics allow capacity to be measured on the execution machine.

Each delivered usage event receives a unique sequential `event_id`. The worker
reports when it starts the event and exactly one terminal outcome: `applied`
(every pod write succeeded), `empty` (the workload exists but has no emulated
pod to receive usage), `target_absent` (the deployment is gone; removing its
usage objects is cleanup, not application), `failed` or `cancelled`. `completed`
keeps its previous meaning and counts the first three; only `applied` proves
written usage, and `target_absent` produces a warning. A duplicate or unknown
acknowledgement is a protocol error and fails the run without being counted
again. Because outcomes may arrive out of order, the report keeps the
contiguous `acknowledged_through` watermark separately from
`highest_acknowledged` and counts the gaps between them.

The existing `lag_real`/`lag_logical` fields still measure the delay until the
worker starts an event. `lag.usage.completion_lag` measures replay events from
their original deadline until their terminal outcome, including queue wait and
execution; setup events have no replay deadline and are excluded from it.
`progress.usage.execution` holds the per-event execution time, and
`progress.usage.acknowledgements` holds active and pending counts, their
maxima, and the oldest pending event with its age past its deadline (or since
submission for setup events). Maxima of that age are sampled whenever the
coordinator reads worker status. Only aggregates and one worst example are
recorded; individual acknowledgements are not exported. With HPA or Karpenter
(1× only) these remain measurements: lateness is reported but does not by itself
fail the run. Without autoscalers, the limit below applies.

## Coordinated replay and the usage completion limit

Without HPA or Karpenter, at 1× and at higher factors, one coordinator replays
infrastructure and workloads together over the ordered union of their
timestamps, from the common origin. For each instant it waits for the original
deadline, creates nodes, applies workload objects and then scale actions,
publishes every set-usage event of the instant, waits until each of those event
ids has a terminal acknowledgement, deletes workloads and finally deletes nodes.
Usage of an instant therefore completes before any later topology change and
before the deletions of its own instant. The barrier is the set of event ids,
never the highest id or a queue size. Waiting for a barrier makes the next
instant start late but never moves its deadline. Entries keep their input order
within each category and are all counted, including empty and not applicable
ones; static producers still wait through the trace duration. Independent
workloads still run in parallel in the usage worker. With HPA or Karpenter,
autoscalers change topology outside the trace, so the two producers keep
running independently at 1×.

Each coordinated usage event carries the expected topology from the API
response of the last confirmed mutation, including setup (deployment UID,
generation and replicas), or expected absence. The worker allows a bounded
cache catch-up for expected changes. A remaining difference is recorded as a
warning and usage is reconciled against the observed state. Native workloads
such as coredns that were not expected by the trace do not block the queue.
Missing targets remain explicit `target_absent` outcomes, not written usage.

The 30-logical-second threshold only records lateness. It imposes no deadline
on events, topology observation or writes, and does not cancel the replay.
Every accepted event is handled and the remaining instants run even when usage
is late or topology differs. API requests retain their real timeouts. A dead
worker, API/protocol error, required collection failure or lack of actual
progress remains an operational failure. The instant barrier uses the existing
230-real-second inactivity budget, reset by API activity or terminal outcomes;
healthy slow work may exceed 30 logical seconds without being stopped.

Acknowledgements confirm API calls, not KWOK observation or fidelity.
`configuration.fidelity_policy` is `advisory`,
`usage_completion_limit_logical` is null, and
`usage_warning_threshold_logical` is 30 for coordinated replay. The additive
`fidelity` field has `assessment: manual`, `temporal_valid: null` and the first
diagnostic timing observation. Topology warnings and their count remain in
warnings and usage progress. Neither diagnostic changes `replay_complete` or
operational success; failed/cancelled operations and actual errors still do.

`progress.coordination` reports instants and barrier waits.
`timing.usage_barrier_real` is included in `producers_real`, while
`usage_drain_real` is the wait left after the last instant. Collection tail,
readiness, watermark and historical freshness checks remain unchanged.
The user accepts fidelity only after inspecting complete exported curves.

Final collection distinguishes node deletion from missing monitoring. It tracks
initial nodes and successfully completed infrastructure replay actions, checks
the current fake-node set, and requires scrape targets for live nodes. When the
replay has removed every emulated node and the API confirms none remain, KWOK
targets are no longer required; healthy kube-state-metrics scrapes still advance
the export watermark. Removed targets left temporarily in discovery are ignored.
A newly live node whose KWOK target is not yet discovered, or discovered but
never scraped, does not hold the watermark for up to 600 real seconds
(`DISCOVERY_GRACE_SECONDS`; discovery took up to 223 s at 5×, where a node arrives
every 60 s). Prometheus does not backfill, so that target has no samples before
its first scrape and nothing is lost by confirming the others. Past the grace,
or if a node already scraped loses its target, collection fails as before.
`collection.target_discovery` reports pending nodes, nodes that waited and the
maximum wait.
Unexpected node disappearance, missing live targets, stale/missing historical
samples and HTTP errors remain collection errors. `run.json` collection metadata
includes expected/live node counts and `kwok_targets_not_required`. Autoscaler
modes retain their existing target policy.

Freshness checks only the points Prometheus returns. A KWOK scrape that fails
leaves a staleness marker, so that node's usage series are simply absent from
the grid point until the next successful scrape, and the cluster sum dips. The
collector therefore counts grid points missing inside each KWOK usage series,
including across batch boundaries; a series that ends (pod deleted) is not a
gap. Missing points cannot be recovered, so the batch is still exported, and
the run records `collection.sample_gaps` (missing points, series, instants and
the worst instants with their logical time) plus a collector error. Each
per-node ServiceMonitor sets the target label `kwok_node`, so `up` and
`scrape_duration_seconds` of different nodes no longer collide; they are
exported as `kwok_up.csv` and `kwok_scrape_duration_seconds.csv` on a
best-effort basis (a failed query is a warning). KWOK usage CSVs gain the
`kwok_node` column. Observed before this check: 30 gap instants at 5× and 3 at
2× on the m4t 1h trace, none in the original Klue.

Those exports located the cause (5× run `0bf3eb86`): every gap instant had
node targets with `up = 0` and a scrape duration at the 3 s timeout. Scrape
duration ramps only 30–150 logical seconds after each trace instant (median
0.6 s, p90 2.9 s) and is ~0.01 s otherwise, i.e. CPU contention while the
instant's pods and usage are applied. The release runs `kwok-controller` as
BestEffort, the lowest CPU weight, and Prometheus requests almost no CPU.
`install-kwok.sh` therefore requests 1 CPU and 256Mi for the controller and
`setup.sh` requests 500m CPU for Prometheus (`configuration-files/
kwok-controller-resources.yaml`, `prometheus-resources.yaml`), without limits.

Freshness uses each series' effective Prometheus scrape interval plus timeout,
with a 1 ms numerical tolerance, both before replay and during historical export.
The collector matches `job` and `instance`, disambiguating by `endpoint`,
`service` and `metrics_path` when available on both series and targets. Workload
labels are excluded from origin matching. Multiple matching targets must agree
on the policy; unknown origins, invalid policies and conflicts fail explicitly.
Kubelet/cAdvisor scrapes are not divided by the speed factor: 30 s/10 s permits
40 real seconds even at 5×, while KWOK at 5× permits only 3 s + 3 s. Kubelet
is catalogued when present without becoming required or entering the watermark.
Removed targets retain their observed policies for historical validation.
Intervals are assumed stable during one execution; arbitrary historical
configuration changes are not reconstructed. Raw values, labels, the query grid
and batch atomicity are unchanged.

Output is automatic: `output_csv_<trace-directory-name>_YYYY-MM-DD-HH:MM:SS`
in the current directory. `--output-dir PATH` is an optional override, and
existing outputs are never overwritten. Preserve
the raw CSVs and `run.json`; their Unix timestamps are real, cumulative CPU is in
physical core-seconds, memory is in bytes, and requests/limits are unscaled.
Logical intervals are 5 s for usage reconciliation, 15 s for KWOK scraping,
and 30 s for kube-state-metrics scraping and the query grid. Real intervals are
these values divided by F (at 5×: 1 s, 3 s, 6 s, 6 s). Factors must also satisfy
the supported whole-millisecond scrape intervals described in the README.

Setup reapplies `kwok-karpenter-install/configuration-files/kube-state-metrics-resources.yaml`
after the kube-prometheus manifests. This overlay gives kube-state-metrics
a 100m request and 1000m limit for CPU and a 512Mi request and 2Gi limit for
memory, and its main HTTPS proxy a 100m request and 500m limit for CPU and a
64Mi request and 256Mi limit for memory. It preserves the telemetry proxy. The
release's 250Mi kube-state-metrics limit was OOMKilled repeatedly with about
4,200 emulated pods at 10×, leaving requests, limits and owner metrics
absent. The release's 40m
main-proxy limit caused scrape timeouts on a large trace even at 1×, and its
40Mi memory limit was OOMKilled at 5× (6 s scrapes), leaving KSM gaps. These
settings provide initial headroom; verify scrape health at each speed factor.
Setup also repairs legacy ServiceMonitor apply metadata before reapplying the
release manifests. Sampling intervals are updated with a patch of endpoints,
so server-owned metadata is never saved into the last-applied configuration.
Setup also patches Prometheus to one replica, Alertmanager to zero replicas
and scales Grafana to zero, after the release manifests restore their
defaults, and the minikube cluster runs etcd with `--unsafe-no-fsync`. Usage
reaches KWOK as pod annotations, so every usage change is a pod PATCH and an
etcd write; at 10× on a large trace these writes and CPU contention set the
replay pace. Collection queries a single Prometheus through the
ClientIP-affine Service and never reads alerts or dashboards, and etcd
durability only matters if the disposable cluster crashes mid-run, so none
of this changes the reported or collected values.
On a fresh cluster, setup waits up to 300 real seconds for the operator to
create the Prometheus pod, then up to 300 real seconds for it to become Ready.
Failures remain visible in the execution log and stop setup with a nonzero code.

## Prepare comparison views locally

The preparer is a separate, explicit command. It does not run during emulation,
contact a cluster, install R, or produce plots:

```bash
python src/prepare_comparison.py --input /results/run-1x --output /results/view-1x
python src/prepare_comparison.py --input /results/run-2x --output /results/view-2x
python src/prepare_comparison.py --input /results/run-5x --output /results/view-5x
```

Each input directory must contain the raw CSVs and its adjacent version 1
`run.json`. Factor and real replay origin come only from that report. The output
must not exist and must be outside the input directory. The report and raw files
are never changed or copied as if they were derived data. A `comparison.json`
manifest records source run identity, revision, report and CSV SHA-256 hashes,
status, factor, origin, retained window, row counts, transformation and warnings.
A directory with this marker cannot be transformed again.

For original/legacy data without a report, explicitly provide factor 1 and the
smallest real Unix timestamp consumed by the R pipeline:

```bash
python src/prepare_comparison.py --input /results/original --output /results/view-original \
  --speed-factor 1 --real-origin <minimum-consumed-unix-timestamp>
```

Do not infer factor from directory names or total duration. Legacy completeness
is unknown; the manifest records the available window rather than inventing
replay boundaries. With `run.json`, the window starts at `timing.origin_unix`
and ends after the recorded `replay_real + tail_real`. An absent tail in a partial
run contributes zero. Preparation and samples beyond that window are removed.
Failed, interrupted or ongoing runs with sufficient timing data can be projected,
but are prominently marked partial. Missing origin or replay duration is an error.
Operational errors and warnings in the source report are also called out.

Every timestamp becomes `(real_timestamp - real_origin) * F`. Labels, including
`exported_namespace` and `exported_pod`, and column order are preserved. No
rounding, interpolation, synthetic origin sample or per-metric shift is applied.
The minimum timestamp after the R consumer's filters must be zero. Otherwise the
preparer fails with an alignment error: the R scripts would subtract another
origin and shift the curves. For legacy data the supplied origin must equal the
minimum consumed timestamp before cropping, too.

Cumulative CPU values are multiplied by F for these explicit counters:
`container_cpu_usage_seconds_total`, `pod_cpu_usage_seconds_total`,
`node_cpu_usage_seconds_total`, and `node_cpu_seconds_total`. Two cores over one
real second at 5× produce a delta of 10 logical core-seconds over five logical
seconds: the derived rate is still two cores. Counter resets and initial samples
remain intact; the R consumer masks negative deltas and the initial undefined
rate. Memory, pod counts, requests, limits and unknown metrics retain their
values. Memory still converts from bytes to GiB by dividing by 1024³.

The preparer requires the R schemas for container CPU, memory working-set (or
usage-bytes as fallback), container resource requests and limits with cpu/memory
resources, pod owner and replicaset owner. Missing files, columns, window samples,
invalid numbers or missing alignment fail before publishing a view. This checks
input compatibility, not the fidelity or completeness of every individual curve.
The derived view is for analysis; use raw physical CSVs for a new tracer input.

## External evaluation on the experiment machine

Run these steps yourself on the target machine, using the same trace, trace
slice, machine capacity, configuration, static/dynamic mode and KWOK version for
all factors. Setup installs the KWOK release pinned in
`kwok-karpenter-install/install-kwok.sh`, the one the usage expressions were
validated with; verify the controller image after recreating a cluster. R and
the packages used by the existing scripts are external prerequisites.

1. Run without HPA/Karpenter, choosing distinct output directories:

   ```bash
   ./execute-emulation.sh --sim --use-cluster <context> --data-path <trace> --speed-factor 1 --output-dir /results/run-1x
   ./execute-emulation.sh --sim --use-cluster <context> --data-path <trace> --speed-factor 2 --output-dir /results/run-2x
   ./execute-emulation.sh --sim --use-cluster <context> --data-path <trace> --speed-factor 5 --output-dir /results/run-5x
   ```

   Cover dynamic infrastructure/workload and at least one static combination
   with the same input slice. Append the appropriate `--static-infra` and/or
   `--static-workload` flags consistently to every factor in that combination.

2. Inspect each `run.json`: `status`, `errors`, `warnings`, `progress`, `lag`,
   `collection` and `observability`. Check event counts, usage acknowledgements,
   queue completion, missing query evaluations, stale scrapes, collection errors
   and application/reconciliation lag. Inspect `fidelity` diagnostics (manual
   assessment, no automatic verdict), `progress.coordination` and outcome counts: no
   `failed`, `cancelled` or unexpected `target_absent` event. Statuses are `running`, `completed`,
   `completed_with_warnings`, `failed` or `interrupted`. A successful API call
   does not prove convergence. A completed run is not automatically faithful.

3. Record `timing.preparation_real`, `replay_real`, `producers_real`,
   `usage_barrier_real`, `usage_drain_real`, `tail_real`,
   `finalization_real`, `total_real`, the requested factor and `effective_factor`.
   The effective factor is scheduled logical duration divided by real replay
   duration, excluding preparation, observation tail and finalization. It is null
   for incomplete replays. Finalization includes the tail; do not add it twice.
   A late but complete run may have a lower effective factor than requested.
   Inspect `phases` for the installation and preparation breakdown, partial
   counts and effective concurrency. Durations are inclusive: do not sum a
   parent with its children. Reports without `phases` remain supported.
   `archive.result=recorded_before_close` marks the internal snapshot before
   the report itself is written and the ZIP closes. For total command time,
   measure externally, for example:

   ```bash
   /usr/bin/time -p ./execute-emulation.sh --sim --use-cluster <context> --data-path <trace> --speed-factor 1 --output-dir /results/timed-1x
   ```

   Use distinct outputs and identical other arguments for the second factor.
   Keep cold installation and already-installed preparation measurements
   separate; the internal `total_real` is not exact time through ZIP readiness.

4. Prepare the original and 1× views and inspect them first:

   ```bash
   Rscript /home/ubuntu/klue/plots-scripts/main_doubleplots.R /results/view-original /results/view-1x /results/plots-original-1x --scenario-a-label=original --scenario-b-label=1x --bucket-size=300
   ```

   Record manual acceptance of the candidate 1× baseline outside `run.json`.
   Only after acceptance compare 1×/2× and 1×/5×:

   ```bash
   Rscript /home/ubuntu/klue/plots-scripts/main_doubleplots.R /results/view-1x /results/view-2x /results/plots-1x-2x --scenario-a-label=1x --scenario-b-label=2x --bucket-size=300
   Rscript /home/ubuntu/klue/plots-scripts/main_doubleplots.R /results/view-1x /results/view-5x /results/plots-1x-5x --scenario-a-label=1x --scenario-b-label=5x --bucket-size=300
   ```

   These paths refer to the existing external R consumer; R scripts are not
   shipped or modified here. Prioritize aggregate pod count, CPU and memory,
   then individual curves. Use 300 logical seconds for all utilization buckets;
   projecting before bucketing makes their boundaries relative to the common
   experiment origin. Never pass accelerated raw CSVs directly as logical time.
   There is no automatic score, numerical fidelity tolerance or acceptance seal.

## Controlled worker experiment

Measure 1×/2×/5× with installed defaults first. Then pass an explicit
`--kwok-workers-config /absolute/path/workers.yaml`, varying one configuration at
a time while keeping machine, input, KWOK image, intervals and mode fixed. The
mapping accepts `podPlayStageParallelism`, `nodePlayStageParallelism` and
`nodeLeaseParallelism`, each a positive uint32 integer; omitted fields retain the
installed values. Without an override, defaults are preserved.

Compare repeated runs for lag, errors, machine resource usage, effective factor,
phase durations and the same visual curves. Record requested and installed
worker counts from `run.json`. Recommend worker values only after measurements;
additional workers are a capacity hypothesis, not a guaranteed speedup.


## Setup capacity and end-to-end acceptance

The factor also selects `min(8, ceil(F))` setup application and bind workers
(one at 1×, two at 1.5×/2×, five at 5×). Independent resources can overlap;
operations on one namespace/kind/name remain serial with isolated object bodies.
Namespaces precede applications, fake nodes precede binds, and all parallel
results are joined. Errors stop preparation. This does not change KWOK workers,
client QPS/burst or usage distribution; usage events keep FIFO order per
workload and concurrent usage writes remain a global limit.

Usage writes share one pool of four writers up to 1× and `min(32, ceil(4 × F))`
above it (8 at 2×, 20 at 5×, 32 from 8×), with a Kubernetes client connection
pool at least that large. A faster replay issues the same writes in less real
time, so the pool grows with the factor. Each usage event waits for all of its
writes, so above 1× usage event workers match the writers (one at 1×, 8 at 2×,
20 at 5×, 32 from 8×); otherwise most writers would stay idle. Writes that cannot change the cluster
are not issued: a usage patch whose pod, with the same UID, already holds the
exact value this worker last wrote and the API server accepted, and a usage
clear for a pod the cache no longer has in the incarnation usage was assigned
to. The comparison uses only the worker's confirmed writes, never annotations
seen in the cache, which may lag behind them; a failed, rejected or interrupted
write drops the record and the next reconciliation writes again. Terminating
pods are still cleared. Patch responses are discarded without deserialization.
`progress.usage.skipped` counts the writes avoided; `progress.usage.api` counts
only requests actually sent. The value KWOK reports for each pod is unchanged.

Above 1×, replay usage is written as a series instead of a static value. The
coordinator extracts every set-usage action of the trace once, grouped by
workload and timestamp, and hands it to the usage process at start; the step is
the smallest difference between set-usage timestamps. A replay event of step T
writes on each emulated pod its usage for every step from T to the last step of
the trace, plus the clock origin and factor of the event, and KWOK picks the
current step from its wall clock (origin + T / F). The series of a workload is
projected with the assignment engine on a copy of its state, with the current
pods and limits fixed and every later action resolved in trace order. It is
projected again only when the topology signature (deployment UID, pod names,
UIDs and limits) changes, or when the real resolution of a step differs from
the projected value or mapping; several actions of one workload at the same
step are all resolved, and only the last one is compared. Otherwise a pod is
patched only when this worker's confirmed series for that UID, origin and factor
differs from the projection from T on, so most events need no write. Setup
events, factors up to 1× and traces whose set-usage timestamps are not multiples
of one step keep the static path; the last case is a warning.

`progress.usage.series` holds `enabled`, `step`, the `reason` when disabled,
accepted series `writes`, `steps_written`, `max_steps`, `max_patch_bytes`,
`projections` by reason (`first`, `topology`, `divergence`), `covered_events`
(events that needed neither a projection nor a write) and `early_writes`
(series accepted before the scheduled time of their first step, during which
KWOK reports the step key left by an earlier series or else the static value,
the last step of the trace; a warning when not zero). `lag.usage`
keeps measuring event processing, so a covered event shows a low lag even though
KWOK switched to its value at the scheduled time of its step. Because the value
now follows the clock rather than the replay, `usage_topology_skew` records the
maximum and mean workload replay lag in real seconds and in steps
(lag × F / STEP) and the one-step limit `STEP / F`; above it, usage of later
steps was shown on the topology of earlier steps, which is a warning. The lag is
the start delay of each workload replay entry; the time its topology calls take
is not included, so the skew can be slightly understated.

Setup identifies fake nodes explicitly, ignoring real-node counts and rejecting
extra fake nodes. NodeClaims resolve their destination via `status.nodeName`.
Pod creation requires exact per-namespace/workload-owner coverage, using the
`deployment` label produced by the trace generator. Pre-existing workload pods
cannot satisfy creation. Other owners/namespaces cannot fill missing coverage.
Initial placement follows the original Klue: when an owner has more or fewer
pods than allocation slots, the existing pods fill the slots in order and a
`pods_mapping` warning is recorded; only duplicate pod names stop preparation.
Creation accepts Pending pods before custom binds. Afterwards the same pod UIDs
must appear on the mapped nodes, Running with a True Ready condition, before
replay; surplus pods without a destination stay Pending and are not awaited. Setup uses 600-real-second global deadlines for node convergence, pod
creation and post-bind operational readiness, with bounded API requests. They
are not scaled by F or used as target durations; expiry fails with pending
identities. These are initial limits whose sufficiency needs reference-machine
validation. Usage acknowledgements and existing metrics freshness/readiness
remain required before establishing the common origin.

Evaluate total command wall time through the closed ZIP, not just replay or
`timing.total_real` (which is recorded before archive closure). Use at least
three paired 1×/2× runs with alternating order, the same candidate revision,
trace, machine, modes, versions and clean initial state. Separate cold install
from already-installed preparation. Record medians, dispersion and the dominant
setup/replay/finalization stages, backlog, input/image identities, collection
coverage and logical grid counts. The experimental total-time target is
`median(T2) / median(T1) <= 0.55`, with no material candidate-1× regression
against the approved reference. It is not a replay-factor guarantee.

Accept duration and fidelity together: inspect candidate 1× against the approved
reference, then candidate 2× against candidate 1×, using the comparison views
above with a common origin, identical logical buckets and no interpolation.
Check initial transitions, aggregate pods, CPU, memory and individual curves.
Keep raw counters/CSVs unchanged; shorter setup changes their initial history.
There is no numerical fidelity tolerance implied by the 10% timing margin.
A faster setup or passing unit tests alone does not establish the total target.
If API/KWOK capacity or replay backlog prevents it, report the remaining budget
and bottleneck without shortening convergence waits, dropping events or
relaxing collection freshness. Store plots and the manual acceptance separately
from `run.json`.
