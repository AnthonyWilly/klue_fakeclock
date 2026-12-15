import io
import json
from pathlib import Path
import subprocess
import sys

import pytest
import yaml

import hpa_timing


ROOT = Path(__file__).resolve().parents[2]
SYNC = '--horizontal-pod-autoscaler-sync-period'
DOWNSCALE = '--horizontal-pod-autoscaler-downscale-stabilization'
QPS = '--kube-api-qps'

MANIFEST = '''apiVersion: v1
kind: Pod
metadata:
  labels:
    component: kube-controller-manager
    tier: control-plane
  name: kube-controller-manager
  namespace: kube-system
spec:
  containers:
  - command:
    - kube-controller-manager
    - --allocate-node-cidrs=true
    - --leader-elect=false
    image: registry.k8s.io/kube-controller-manager:v1.37.0
    name: kube-controller-manager
    volumeMounts:
    - mountPath: /etc/kubernetes/controller-manager.conf
      name: kubeconfig
      readOnly: true
  hostNetwork: true
  volumes:
  - hostPath:
      path: /etc/kubernetes/controller-manager.conf
    name: kubeconfig
'''


def run(target, factor, text):
    stdin, stdout = sys.stdin, sys.stdout
    sys.stdin, sys.stdout = io.StringIO(text), io.StringIO()
    try:
        code = hpa_timing.main([target, f'--speed-factor={factor}'])
        return code, sys.stdout.getvalue()
    finally:
        sys.stdin, sys.stdout = stdin, stdout


def command(text):
    return yaml.safe_load(text)['spec']['containers'][0]['command']


def test_controller_flags_by_factor():
    assert hpa_timing.controller_flags(1) == {}
    assert hpa_timing.controller_flags(2) == {
        SYNC: '7500ms', DOWNSCALE: '150000ms',
        '--horizontal-pod-autoscaler-cpu-initialization-period': '150000ms',
        '--horizontal-pod-autoscaler-initial-readiness-delay': '15000ms',
        '--concurrent-horizontal-pod-autoscaler-syncs': '10', QPS: '40', '--kube-api-burst': '60'}
    assert hpa_timing.controller_flags(1.6) == {
        SYNC: '9375ms', DOWNSCALE: '187500ms',
        '--horizontal-pod-autoscaler-cpu-initialization-period': '187500ms',
        '--horizontal-pod-autoscaler-initial-readiness-delay': '18750ms',
        '--concurrent-horizontal-pod-autoscaler-syncs': '8', QPS: '32', '--kube-api-burst': '48'}
    assert hpa_timing.controller_flags(1.25)[QPS] == '25'
    assert hpa_timing.controller_flags(1.25)['--concurrent-horizontal-pod-autoscaler-syncs'] == '7'
    assert hpa_timing.controller_flags(1.25)['--kube-api-burst'] == '38'


def test_metrics_resolution_and_summary():
    assert hpa_timing.metrics_resolution(1) == '60s'
    assert hpa_timing.metrics_resolution(2) == '30s'
    assert hpa_timing.metrics_resolution(1.6) == '37500ms'
    assert hpa_timing.metrics_resolution(6) == '10s'
    summary = hpa_timing.summary(2)
    assert summary == dict(speed_factor=2, controller_flags=hpa_timing.controller_flags(2),
                           metrics_resolution='30s')
    json.dumps(summary)
    with pytest.raises(ValueError, match='<= 6'):
        hpa_timing.summary(8)


def test_controller_unchanged_at_one_is_echoed_byte_for_byte():
    text = MANIFEST.replace('readOnly: true', 'readOnly:   true  # keep')
    assert run('controller-manager', 1, text) == (0, text)


def test_controller_change_then_idempotent():
    code, changed = run('controller-manager', 2, MANIFEST)
    assert code == 10
    result = command(changed)
    assert result[:3] == command(MANIFEST)
    assert result[3:] == [f'{flag}={value}' for flag, value in hpa_timing.controller_flags(2).items()]
    assert yaml.safe_load(changed)['spec']['volumes'] == yaml.safe_load(MANIFEST)['spec']['volumes']
    assert run('controller-manager', 2, changed) == (0, changed)
    # Returning to 1x removes every managed flag.
    code, restored = run('controller-manager', 1, changed)
    assert code == 10 and command(restored) == command(MANIFEST)


def test_controller_replaces_every_form_and_keeps_other_flags():
    manifest = yaml.safe_load(MANIFEST)
    manifest['spec']['containers'][0]['command'] += [
        f'{SYNC}=5s', DOWNSCALE, '2m', f'{SYNC}=3750ms', QPS, '80', '--kube-api-burst=120',
        '--horizontal-pod-autoscaler-tolerance=0.1', '--bind-address=127.0.0.1']
    code, text = run('controller-manager', 2, yaml.safe_dump(manifest))
    assert code == 10
    result = command(text)
    assert result[:5] == ['kube-controller-manager', '--allocate-node-cidrs=true', '--leader-elect=false',
                          '--horizontal-pod-autoscaler-tolerance=0.1', '--bind-address=127.0.0.1']
    assert hpa_timing.extract_flags(result) == hpa_timing.controller_flags(2)
    assert len(result) == 5 + len(hpa_timing.CONTROLLER_FLAGS)


def test_extract_flags_and_mismatches():
    arguments = ['kube-controller-manager', f'{SYNC}=15s', QPS, '20', '--other=1']
    observed = hpa_timing.extract_flags(arguments)
    assert observed == {SYNC: '15s', QPS: '20'}
    # Explicit defaults are equivalent to absent flags.
    assert hpa_timing.controller_mismatches(observed, 1) == {}
    accelerated = hpa_timing.extract_flags([f'{k}={v}' for k, v in hpa_timing.controller_flags(2).items()])
    assert hpa_timing.controller_mismatches(accelerated, 2) == {}
    assert hpa_timing.controller_mismatches({SYNC: '7.5s'}, 2)[DOWNSCALE] == dict(
        expected='150000ms', observed=None)
    assert set(hpa_timing.controller_mismatches(accelerated, 1)) == set(hpa_timing.CONTROLLER_FLAGS)
    assert SYNC in hpa_timing.controller_mismatches({SYNC: 'bogus'}, 1)
    assert hpa_timing.resolution_matches(None, 1) and hpa_timing.resolution_matches('1m0s', 1)
    assert hpa_timing.resolution_matches('30000ms', 2) and not hpa_timing.resolution_matches('60s', 2)


def deployment(args):
    return json.dumps({'spec': {'template': {'spec': {'containers': [
        {'name': 'metrics-server', 'image': 'metrics-server:v0.9.0', 'args': args}]}}}})


def test_metrics_server_patch_replaces_and_appends():
    base = ['--cert-dir=/tmp', '--secure-port=4443', '--kubelet-insecure-tls']
    code, patch = run('metrics-server', 2, deployment(base + ['--metric-resolution=60s']))
    assert code == 10
    assert json.loads(patch) == {'spec': {'template': {'spec': {'containers': [
        {'name': 'metrics-server', 'args': base + ['--metric-resolution=30s']}]}}}}
    code, patch = run('metrics-server', 2, deployment(base[:1] + ['--metric-resolution', '60s'] + base[1:]))
    assert code == 10
    assert json.loads(patch)['spec']['template']['spec']['containers'][0]['args'] == \
        base[:1] + ['--metric-resolution=30s'] + base[1:]
    middle = base[:2] + ['--metric-resolution=60s'] + base[2:]
    assert run('metrics-server', 1, deployment(middle))[0] == 0
    code, patch = run('metrics-server', 2, deployment(middle + ['--metric-resolution=15s']))
    assert code == 10
    assert json.loads(patch)['spec']['template']['spec']['containers'][0]['args'] == \
        base[:2] + ['--metric-resolution=30s'] + base[2:]
    code, patch = run('metrics-server', 2, deployment(base))
    assert code == 10
    assert json.loads(patch)['spec']['template']['spec']['containers'][0]['args'] == base + ['--metric-resolution=30s']
    code, _ = run('metrics-server', 1, deployment(base + ['--metric-resolution=60s']))
    assert code == 0
    code, _ = run('metrics-server', 2, deployment(base + ['--metric-resolution=30s']))
    assert code == 0


@pytest.mark.parametrize('target,text', [
    ('controller-manager', MANIFEST.replace('name: kube-controller-manager\n    volumeMounts', 'name: other\n    volumeMounts')),
    ('controller-manager', 'not: [a manifest'),
    ('metrics-server', json.dumps({'spec': {'template': {'spec': {'containers': [{'name': 'other'}]}}}})),
    ('metrics-server', '{}'),
])
def test_cli_rejects_missing_container(target, text):
    result = subprocess.run([sys.executable, str(ROOT / 'src/hpa_timing.py'), target, '--speed-factor=2'],
                            input=text, capture_output=True, text=True, timeout=10)
    assert result.returncode == 2
    assert 'error:' in result.stderr


def test_cli_rejects_invalid_factor_and_reports_change_code():
    result = subprocess.run([sys.executable, str(ROOT / 'src/hpa_timing.py'), 'controller-manager',
                             '--speed-factor=8'], input=MANIFEST, capture_output=True, text=True, timeout=10)
    assert result.returncode == 2 and '<= 6' in result.stderr
    result = subprocess.run([sys.executable, str(ROOT / 'src/hpa_timing.py'), 'controller-manager',
                             '--speed-factor=2'], input=MANIFEST, capture_output=True, text=True, timeout=10)
    assert result.returncode == 10
    assert command(result.stdout)[-1] == '--kube-api-burst=60'
