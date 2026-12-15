"""configure_hpa_timing from the real setup.sh, against stub minikube/kubectl."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest
import yaml

from test_hpa_timing import MANIFEST


ROOT = Path(__file__).resolve().parents[2]
# Argument order of the minikube metrics-server addon.
ADDON_ARGS = ['--cert-dir=/tmp', '--secure-port=4443',
              '--kubelet-preferred-address-types=InternalIP,ExternalIP,Hostname',
              '--kubelet-use-node-status-port', '--metric-resolution=60s', '--kubelet-insecure-tls']

MINIKUBE = '''#!/bin/bash
echo "minikube $*" >> "$STATE/log"
if [[ $1 == ssh && $4 == cat ]]; then cat "$STATE/node-manifest"
elif [[ $1 == cp ]]; then cp "$2" "$STATE/staged"
elif [[ $1 == ssh && $4 == install ]]; then
    cp "$STATE/staged" "$STATE/node-manifest"
    [[ -f $STATE/restarts ]] && date -u +%Y-%m-%dT%H:%M:%SZ > "$STATE/started"
    [[ -f $STATE/new-leader ]] && printf new > "$STATE/holder" && date -u +%Y-%m-%dT%H:%M:%S.%6NZ > "$STATE/renew"
fi
exit 0
'''

KUBECTL = f'''#!{sys.executable}
import json, os, sys
import yaml
state = os.environ['STATE']
args = [a for a in sys.argv[1:] if not a.startswith('--request-timeout')]
with open(os.path.join(state, 'log'), 'a') as log:
    log.write('kubectl ' + ' '.join(args) + '\\n')
def read(name):
    with open(os.path.join(state, name)) as stream:
        return stream.read().strip()
text = ' '.join(args)
if 'get pods -l component=kube-controller-manager' in text:
    print('pod/kube-controller-manager-minikube')
elif 'get pod/' in text and 'Ready' in text:
    print('True', end='')
elif 'get pod/' in text and 'startedAt' in text:
    print(read('started'), end='')
elif 'get pod/' in text and '-o json' in text:
    print(json.dumps(yaml.safe_load(read('node-manifest'))))
elif 'get lease' in text:
    if not os.path.exists(os.path.join(state, 'holder')):
        if '--ignore-not-found' in text:
            sys.exit(0)
        sys.exit('Error from server (NotFound)')
    print(read('holder') if 'holderIdentity' in text else read('renew'), end='')
elif 'get deployment metrics-server' in text:
    print(read('metrics-server.json'))
elif 'patch deployment metrics-server' in text:
    with open(args[-1]) as stream:
        patch = json.load(stream)
    with open(os.path.join(state, 'patch.json'), 'w') as stream:
        json.dump(patch, stream)
elif 'rollout status' in text:
    pass
else:
    sys.exit('unexpected kubectl call: ' + text)
'''


def phase_script(timeout):
    setup = (ROOT / 'kwok-karpenter-install/setup.sh').read_text()
    start = setup.index('HPA_TIMING=')
    marker = 'if [[ ${KLUE_HPA:-} == "hpa-on" ]]; then'
    end = setup.index('\nfi\n', setup.index(marker)) + 4
    block = setup[start:end].replace('HPA_TIMEOUT_SECONDS=180', f'HPA_TIMEOUT_SECONDS={timeout}')
    assert 'HPA_TIMEOUT_SECONDS=180' in setup[start:end]
    return ('set -e -o pipefail\n'
            f'SCRIPT_DIR={ROOT / "kwok-karpenter-install"}\n'
            'setup_phase() { echo "PHASE $1"; }\n'
            f'python3() {{ {sys.executable} "$@"; }}\n' + block)


@pytest.fixture
def cluster(tmp_path):
    state = tmp_path / 'state'
    state.mkdir()
    bindir = tmp_path / 'bin'
    bindir.mkdir()
    for name, text in (('minikube', MINIKUBE), ('kubectl', KUBECTL)):
        (bindir / name).write_text(text)
        (bindir / name).chmod(0o755)
    (state / 'started').write_text('2020-01-01T00:00:00Z')
    (state / 'metrics-server.json').write_text(json.dumps({'spec': {'template': {'spec': {'containers': [
        {'name': 'metrics-server', 'args': ADDON_ARGS}]}}}}))

    def run(factor, manifest=MANIFEST, restarts=True, lease=None, new_leader=False, timeout=180, hpa='hpa-on'):
        (state / 'node-manifest').write_text(manifest)
        for name in ('restarts', 'new-leader', 'holder', 'renew', 'patch.json', 'log'):
            (state / name).unlink(missing_ok=True)
        if restarts:
            (state / 'restarts').touch()
        if new_leader:
            (state / 'new-leader').touch()
        if lease is not None:
            (state / 'holder').write_text(lease)
            (state / 'renew').write_text('2020-01-01T00:00:00.000000Z')
        script = tmp_path / 'phase.sh'
        script.write_text(phase_script(timeout))
        env = dict(os.environ, PATH=str(bindir) + os.pathsep + os.environ['PATH'], STATE=str(state),
                   KLUE_HPA=hpa, KLUE_SPEED_FACTOR=str(factor))
        result = subprocess.run(['bash', str(script)], env=env, capture_output=True, text=True, timeout=60)
        log = (state / 'log').read_text().splitlines() if (state / 'log').exists() else []
        patch = json.loads((state / 'patch.json').read_text()) if (state / 'patch.json').exists() else None
        node = yaml.safe_load((state / 'node-manifest').read_text())
        return result, log, patch, node['spec']['containers'][0]['command']
    return run


def installs(log):
    return [line for line in log if line.startswith('minikube ssh -- sudo install')]


def test_fresh_cluster_at_one_changes_nothing(cluster):
    result, log, patch, command = cluster(1)
    assert result.returncode == 0, result.stdout + result.stderr
    assert installs(log) == [] and patch is None
    assert 'already match' in result.stdout and 'already matches' in result.stdout


def test_accelerated_without_leader_election_waits_for_restarted_pod(cluster):
    result, log, patch, command = cluster(2)
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(installs(log)) == 1
    assert installs(log)[0].endswith('/tmp/klue-kube-controller-manager.yaml '
                                      '/etc/kubernetes/manifests/kube-controller-manager.yaml')
    assert not any('/etc/kubernetes/manifests' in line for line in log if line.startswith('minikube cp'))
    assert '--horizontal-pod-autoscaler-sync-period=7500ms' in command
    args = patch['spec']['template']['spec']['containers'][0]['args']
    assert args == [arg.replace('=60s', '=30s') for arg in ADDON_ARGS]
    # Applying again is a no-op for the controller.
    result, log, _, _ = cluster(2, manifest=yaml.safe_dump(
        dict(yaml.safe_load(MANIFEST), spec=dict(yaml.safe_load(MANIFEST)['spec'], containers=[
            dict(yaml.safe_load(MANIFEST)['spec']['containers'][0], command=command)]))))
    assert result.returncode == 0 and installs(log) == []


def test_accelerated_fails_when_controller_does_not_restart(cluster):
    result, log, patch, _ = cluster(2, restarts=False, timeout=3)
    assert result.returncode != 0
    assert 'did not restart' in result.stdout
    assert patch is None


ELECTED = MANIFEST.replace('--leader-elect=false', '--leader-elect=true')


def test_leader_election_requires_new_lease_holder(cluster):
    result, _, _, _ = cluster(2, manifest=ELECTED, lease='old', new_leader=True)
    assert result.returncode == 0, result.stdout + result.stderr
    result, _, _, _ = cluster(2, manifest=ELECTED, lease='old', new_leader=False, timeout=3)
    assert result.returncode != 0 and 'did not restart' in result.stdout


def test_phase_skipped_without_hpa(cluster):
    result, log, patch, _ = cluster(2, hpa='hpa-off')
    assert result.returncode == 0 and log == [] and patch is None
