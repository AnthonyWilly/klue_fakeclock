"""Scale the clocks that drive HPA decisions on a minikube cluster.

HPAs are applied without ``spec.behavior``, so the controller uses its legacy
algorithm. Its time inputs come from kube-controller-manager flags (sync
period, downscale stabilization, CPU initialization and readiness delay) and
from the metrics-server resolution. At speed factor F every one of them is
divided by F. API throughput (QPS, burst and concurrent HPA syncs) is
multiplied by F so the logical-time throughput for the same number of HPAs is
unchanged. At F = 1 the desired state is the absence of every managed flag,
i.e. the binary defaults, and the metrics-server addon resolution.

CLI (stdin -> stdout): exit 0 when nothing needs to change (input echoed byte
for byte for the controller manifest), exit 10 when the output must be applied,
exit 2 on invalid input.
"""
import argparse
import copy
import json
import math
import re
import sys

from experiment_clock import validate_speed_factor
from sampling import duration

CONTROLLER_CONTAINER = 'kube-controller-manager'
METRICS_SERVER_CONTAINER = 'metrics-server'
METRIC_RESOLUTION = '--metric-resolution'
# metrics-server addon value; also the resolution of the 1x reference runs.
METRICS_RESOLUTION_MS = 60000
CHANGED = 10

# flag -> (kind, kube-controller-manager default). Durations in milliseconds.
CONTROLLER_FLAGS = {
    '--horizontal-pod-autoscaler-sync-period': ('duration', 15000),
    '--horizontal-pod-autoscaler-downscale-stabilization': ('duration', 300000),
    '--horizontal-pod-autoscaler-cpu-initialization-period': ('duration', 300000),
    '--horizontal-pod-autoscaler-initial-readiness-delay': ('duration', 30000),
    '--concurrent-horizontal-pod-autoscaler-syncs': ('ceil', 5),
    '--kube-api-qps': ('rate', 20),
    '--kube-api-burst': ('ceil', 30),
}

_DURATION_UNITS = {'h': 3600000, 'm': 60000, 's': 1000, 'ms': 1, 'us': 1e-3, 'µs': 1e-3, 'μs': 1e-3, 'ns': 1e-6}
_DURATION_PART = re.compile(r'(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)')


def parse_duration_ms(value):
    """Parse a Go duration string into milliseconds."""
    text = str(value).strip()
    sign = -1 if text.startswith('-') else 1
    text = text.lstrip('+-')
    if text == '0':
        return 0
    position, total = 0, 0.0
    for match in _DURATION_PART.finditer(text):
        if match.start() != position:
            break
        total += float(match.group(1)) * _DURATION_UNITS[match.group(2)]
        position = match.end()
    if not text or position != len(text):
        raise ValueError(f'invalid duration: {value!r}')
    return sign * total


def _scaled(base, factor):
    # Remove float noise such as 5 * 1.1 = 5.500000000000001 before rounding up.
    return round(base * factor, 9)


def _format_number(value):
    return f'{round(value, 3):.3f}'.rstrip('0').rstrip('.')


def controller_flags(speed_factor):
    """Desired kube-controller-manager flags; empty at 1x (binary defaults)."""
    factor = validate_speed_factor(speed_factor, hpa=True)
    if factor == 1:
        return {}
    flags = {}
    for flag, (kind, default) in CONTROLLER_FLAGS.items():
        if kind == 'duration':
            # Exact: validation requires 15000 / F to be whole and the others are multiples of it.
            flags[flag] = f'{round(default / factor)}ms'
        elif kind == 'ceil':
            flags[flag] = str(math.ceil(_scaled(default, factor)))
        else:
            flags[flag] = _format_number(_scaled(default, factor))
    return flags


def metrics_resolution(speed_factor):
    factor = validate_speed_factor(speed_factor, hpa=True)
    return duration(METRICS_RESOLUTION_MS / 1000 / factor)


def summary(speed_factor):
    """Serializable desired state recorded in the run report."""
    factor = validate_speed_factor(speed_factor, hpa=True)
    return dict(speed_factor=factor, controller_flags=controller_flags(factor),
                metrics_resolution=metrics_resolution(factor))


def _strip(arguments, names):
    """Return arguments without the named flags, in --f=v or --f v form."""
    result, skip = [], False
    for item in arguments:
        if skip:
            skip = False
            continue
        name = item.split('=', 1)[0]
        if name in names:
            skip = '=' not in item
            continue
        result.append(item)
    return result


def extract_flags(arguments, names=tuple(CONTROLLER_FLAGS)):
    """Values of the named flags in a container command/args list; last wins."""
    values = {}
    arguments = list(arguments or [])
    for index, item in enumerate(arguments):
        name, separator, value = str(item).partition('=')
        if name in names:
            if separator:
                values[name] = value
            elif index + 1 < len(arguments):
                values[name] = str(arguments[index + 1])
    return values


def _normalize(flag, value):
    kind = CONTROLLER_FLAGS[flag][0]
    return parse_duration_ms(value) if kind == 'duration' else float(value)


def controller_mismatches(observed, speed_factor):
    """Managed flags whose effective value differs from the desired one."""
    desired = controller_flags(speed_factor)
    differences = {}
    for flag, (_, default) in CONTROLLER_FLAGS.items():
        want = _normalize(flag, desired[flag]) if flag in desired else default
        actual = observed.get(flag)
        try:
            have = default if actual is None else _normalize(flag, actual)
        except ValueError:
            have = None
        if have is None or not math.isclose(have, want, rel_tol=0, abs_tol=1e-6):
            differences[flag] = dict(expected=desired.get(flag), observed=actual)
    return differences


def resolution_matches(observed, speed_factor):
    want = parse_duration_ms(metrics_resolution(speed_factor))
    try:
        have = METRICS_RESOLUTION_MS if observed is None else parse_duration_ms(observed)
    except ValueError:
        return False
    return math.isclose(have, want, rel_tol=0, abs_tol=1e-6)


def _container(containers, name):
    matches = [item for item in containers or [] if isinstance(item, dict) and item.get('name') == name]
    if len(matches) != 1:
        raise ValueError(f'manifest does not contain one {name} container')
    return matches[0]


def controller_command(manifest, speed_factor):
    """Return (command, changed) for a kube-controller-manager static pod."""
    container = _container((manifest or {}).get('spec', {}).get('containers'), CONTROLLER_CONTAINER)
    command = container.get('command')
    if not isinstance(command, list) or not command:
        raise ValueError(f'{CONTROLLER_CONTAINER} container has no command')
    result = _strip(command, CONTROLLER_FLAGS)
    result += [f'{flag}={value}' for flag, value in controller_flags(speed_factor).items()]
    return result, result != command


def configure_controller(text, speed_factor):
    """Return (yaml text, changed); unchanged input is returned verbatim."""
    import yaml
    try:
        manifest = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise ValueError(f'invalid controller manifest: {error}') from error
    if not isinstance(manifest, dict):
        raise ValueError('invalid controller manifest')
    command, changed = controller_command(manifest, speed_factor)
    if not changed:
        return text, False
    result = copy.deepcopy(manifest)
    _container(result['spec']['containers'], CONTROLLER_CONTAINER)['command'] = command
    return yaml.safe_dump(result, sort_keys=False), True


def metrics_server_patch(deployment, speed_factor):
    """Return (strategic patch, changed) setting --metric-resolution.

    Container args have no merge key, so the patch carries the complete list.
    """
    try:
        containers = deployment['spec']['template']['spec']['containers']
    except (KeyError, TypeError) as error:
        raise ValueError('invalid metrics-server deployment') from error
    container = _container(containers, METRICS_SERVER_CONTAINER)
    original = list(container.get('args') or [])
    flag = f'{METRIC_RESOLUTION}={metrics_resolution(speed_factor)}'
    # Replace in place to keep the addon's argument order; append when absent.
    positions = [index for index, item in enumerate(original)
                 if str(item).split('=', 1)[0] == METRIC_RESOLUTION]
    if positions:
        args = _strip(original[:positions[0]], (METRIC_RESOLUTION,)) + [flag] + \
            _strip(original[positions[0]:], (METRIC_RESOLUTION,))
    else:
        args = original + [flag]
    patch = {'spec': {'template': {'spec': {'containers': [
        {'name': METRICS_SERVER_CONTAINER, 'args': args}]}}}}
    return patch, args != original


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('target', choices=('controller-manager', 'metrics-server'))
    parser.add_argument('--speed-factor', default='1')
    args = parser.parse_args(argv)
    text = sys.stdin.read()
    try:
        if args.target == 'controller-manager':
            output, changed = configure_controller(text, args.speed_factor)
        else:
            try:
                deployment = json.loads(text)
            except json.JSONDecodeError as error:
                raise ValueError(f'invalid metrics-server deployment: {error}') from error
            patch, changed = metrics_server_patch(deployment, args.speed_factor)
            output = json.dumps(patch)
    except (ValueError, KeyError, TypeError) as error:
        parser.error(str(error))
    sys.stdout.write(output)
    return CHANGED if changed else 0


if __name__ == '__main__':
    sys.exit(main())
