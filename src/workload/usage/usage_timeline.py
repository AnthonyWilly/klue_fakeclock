"""Future set-usage actions of a replay, grouped by workload and trace step.

Above 1x the usage process writes on each emulated pod the series of its
usage from the current step to the end of the trace, and KWOK picks the value
of the current step by its clock. Projecting that series needs the usage
actions of later steps, which this module extracts once, in the coordinator,
before the usage process starts.

The structure is compact and picklable::

    {(namespace, workload): ((timestamp, (action, ...)), ...)}

with timestamps in increasing order, the actions of one timestamp in trace
order, and each action a tuple of ``(pod_name, cpu, memory)`` converted as
the usage process converts an event (:func:`convert_usage`).
"""

import numbers


def convert_usage(usage):
    """``(cpu, memory)`` of one real pod as a set-usage event delivers it."""
    return usage.get("cpu"), int(usage.get("memory"))


def usage_action_map(namespace, action):
    """Real pod usage map of one timeline action, as ``resolve`` takes it."""
    return {(namespace, pod): {"cpu": cpu, "memory": memory} for pod, cpu, memory in action}


def _integral(value):
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        return None
    if isinstance(value, numbers.Integral):
        return int(value)
    return int(value) if float(value).is_integer() else None


def build_usage_timeline(emulation):
    """Return ``(timeline, step, reason)`` for the replay entries ``emulation``.

    ``step`` is the smallest difference between distinct set-usage
    timestamps. When no common step exists (fewer than two distinct
    timestamps, a timestamp that is not a non-negative integer, or one that
    is not a multiple of ``step``), ``timeline`` and ``step`` are None and
    ``reason`` says why; usage then stays on the static path.
    """
    grouped = {}
    timestamps = set()
    for entry in emulation:
        for action in entry.get("workload_actions", ()):
            if action.get("action") != "set-usage":
                continue
            timestamp = _integral(entry["timestamp"])
            if timestamp is None or timestamp < 0:
                return None, None, f"set-usage timestamp {entry['timestamp']!r} is not a non-negative integer"
            timestamps.add(timestamp)
            pods = tuple((pod, *convert_usage(usage)) for pod, usage in action.get("pods", {}).items())
            steps = grouped.setdefault((action.get("namespace"), action.get("name")), {})
            steps.setdefault(timestamp, []).append(pods)
    ordered = sorted(timestamps)
    if len(ordered) < 2:
        return None, None, "fewer than two distinct set-usage timestamps"
    step = min(b - a for a, b in zip(ordered, ordered[1:]))
    off_grid = [timestamp for timestamp in ordered if timestamp % step]
    if off_grid:
        return None, None, (f"set-usage timestamps {off_grid[:5]} are not multiples of the "
                            f"smallest step {step}")
    timeline = {key: tuple((timestamp, tuple(actions)) for timestamp, actions in sorted(steps.items()))
                for key, steps in grouped.items()}
    return timeline, step, None
