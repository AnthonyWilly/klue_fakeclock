"""Pod annotations read by the klue-usage-from-annotation ClusterResourceUsage.

A pod reports usage only for the container named by ``CONTAINER``. Its usage
is either static (``CPU`` and ``MEMORY``) or a series with one value per trace
step. A series also records the clock that maps wall time to trace time:
``ORIGIN`` (unix seconds of trace time 0), ``FACTOR`` (speed factor) and
``STEP`` (trace seconds per step). KWOK reads the key of the current step and
falls back to the static keys when that key or any clock key is missing.

Keep the keys in sync with
kwok-karpenter-install/configuration-files/usage-from-annotation.yaml.
"""

import math
import numbers

CONTAINER = "klue.io/usage-container"
CPU = "klue.io/usage-cpu"
MEMORY = "klue.io/usage-memory"
ORIGIN = "klue.io/usage-origin"
FACTOR = "klue.io/usage-factor"
STEP = "klue.io/usage-step"

CPU_STEP_PREFIX = CPU + "-"
MEMORY_STEP_PREFIX = MEMORY + "-"


def cpu_step_key(timestamp):
    """Annotation holding the CPU usage of the step at trace time ``timestamp``."""
    return f"{CPU_STEP_PREFIX}{_step_timestamp(timestamp)}"


def memory_step_key(timestamp):
    """Annotation holding the memory usage of the step at trace time ``timestamp``."""
    return f"{MEMORY_STEP_PREFIX}{_step_timestamp(timestamp)}"


def usage_patch(container, cpu, memory):
    """Patch that sets the static usage of one container of a pod.

    The clock keys are removed, so a series written earlier stops applying.
    """
    return {"metadata": {"annotations": {
        CONTAINER: container, CPU: cpu, MEMORY: memory,
        ORIGIN: None, FACTOR: None, STEP: None,
    }}}


def series_patch(container, origin, factor, step, series):
    """Patch that sets a usage series for one container of a pod.

    ``series`` maps the trace time of each step to its ``(cpu, memory)``
    quantities, formatted like the static values. It must hold every multiple
    of ``step`` from its first to its last timestamp. The static keys get the
    last step, which KWOK keeps reporting after the series ends.
    """
    step = _positive_int(step, "step")
    timestamps = sorted(_step_timestamp(timestamp) for timestamp in series)
    if not timestamps:
        raise ValueError("usage series is empty")
    if timestamps[0] % step:
        raise ValueError(f"usage series starts at {timestamps[0]}, not a multiple of step {step}")
    expected = list(range(timestamps[0], timestamps[-1] + 1, step))
    if timestamps != expected:
        missing = sorted(set(expected) - set(timestamps))
        detail = f"misses steps {missing[:5]}" if missing else "has steps off the step grid"
        raise ValueError(f"usage series {detail}")

    values = {_step_timestamp(timestamp): value for timestamp, value in series.items()}
    annotations = {
        CONTAINER: container,
        ORIGIN: _decimal(origin, "origin"),
        FACTOR: _decimal(factor, "factor", positive=True),
        STEP: str(step),
    }
    for timestamp in timestamps:
        cpu, memory = values[timestamp]
        annotations[cpu_step_key(timestamp)] = cpu
        annotations[memory_step_key(timestamp)] = memory
    annotations[CPU], annotations[MEMORY] = values[timestamps[-1]]
    return {"metadata": {"annotations": annotations}}


def clear_patch():
    """Patch that removes the usage annotations; KWOK then reports zero.

    Per-step keys stay on the pod but have no effect without ``CONTAINER``.
    """
    return {"metadata": {"annotations": {
        CONTAINER: None, CPU: None, MEMORY: None,
        ORIGIN: None, FACTOR: None, STEP: None,
    }}}


def _is_integer(value):
    return isinstance(value, numbers.Integral) and not isinstance(value, bool)


def _step_timestamp(timestamp):
    if not _is_integer(timestamp) or timestamp < 0:
        raise ValueError(f"step timestamp must be a non-negative integer, got {timestamp!r}")
    return int(timestamp)


def _positive_int(value, name):
    if not _is_integer(value) or value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {value!r}")
    return int(value)


def _decimal(value, name, positive=False):
    if not isinstance(value, numbers.Real) or isinstance(value, bool) or not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    if positive and value <= 0:
        raise ValueError(f"{name} must be positive, got {value!r}")
    # repr keeps every digit of a float, and CEL's double() parses it back.
    return str(int(value)) if _is_integer(value) else repr(float(value))
