"""KWOK and Prometheus get CPU weight so accelerated scrapes do not time out."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / 'kwok-karpenter-install/configuration-files'


def local_patch(tmp_path, obj, patch, kind):
    kubectl = shutil.which('kubectl')
    if kubectl is None:
        pytest.skip('kubectl required for offline merge regression')
    path = tmp_path / 'object.json'
    path.write_text(json.dumps(obj))
    result = subprocess.run([kubectl, 'patch', '--local', '-f', str(path), f'--type={kind}',
                             '--patch-file', str(patch), '-o', 'json'],
                            capture_output=True, text=True, check=True, timeout=10)
    return json.loads(result.stdout)


def test_kwok_controller_leaves_best_effort_without_cpu_limit(tmp_path):
    container = dict(name='kwok-controller', image='kwok:test',
                     args=['--config=/root/.kwok/kwok.yaml', '--node-ip=$(POD_IP)'],
                     volumeMounts=[dict(name='config', mountPath='/root/.kwok/kwok.yaml', subPath='kwok.yaml')])
    deployment = dict(apiVersion='apps/v1', kind='Deployment',
                      metadata=dict(name='kwok-controller', namespace='kube-system'),
                      spec=dict(selector=dict(matchLabels=dict(app='kwok-controller')), template=dict(
                          metadata=dict(labels=dict(app='kwok-controller')), spec=dict(containers=[container]))))
    merged = local_patch(tmp_path, deployment, CONFIG / 'kwok-controller-resources.yaml', 'strategic')
    result = merged['spec']['template']['spec']['containers']
    assert len(result) == 1
    assert result[0]['resources'] == dict(requests=dict(cpu='1000m', memory='256Mi'))
    assert {key: value for key, value in result[0].items() if key != 'resources'} == container


def test_prometheus_cpu_request_keeps_memory_request(tmp_path):
    prometheus = dict(apiVersion='monitoring.coreos.com/v1', kind='Prometheus',
                      metadata=dict(name='k8s', namespace='monitoring'),
                      spec=dict(replicas=2, resources=dict(requests=dict(memory='400Mi'))))
    merged = local_patch(tmp_path, prometheus, CONFIG / 'prometheus-resources.yaml', 'merge')
    assert merged['spec']['resources'] == dict(requests=dict(cpu='500m', memory='400Mi'))
    assert merged['spec']['replicas'] == 1


def test_alertmanager_overlay_stops_replicas(tmp_path):
    alertmanager = dict(apiVersion='monitoring.coreos.com/v1', kind='Alertmanager',
                        metadata=dict(name='main', namespace='monitoring'),
                        spec=dict(replicas=3, resources=dict(requests=dict(memory='100Mi'))))
    merged = local_patch(tmp_path, alertmanager, CONFIG / 'alertmanager-replicas.yaml', 'merge')
    assert merged['spec']['replicas'] == 0
    assert merged['spec']['resources'] == dict(requests=dict(memory='100Mi'))


def test_install_scripts_apply_the_overlays():
    install = (ROOT / 'kwok-karpenter-install/install-kwok.sh').read_text()
    setup = (ROOT / 'kwok-karpenter-install/setup.sh').read_text()
    assert 'kwok-controller-resources.yaml' in install
    assert install.index('kwok-controller-resources.yaml') > install.index('/kwok.yaml')
    assert 'prometheus-resources.yaml' in setup
    assert setup.index('prometheus-resources.yaml') > setup.index('kubectl apply -f kube-prometheus/manifests/')
    assert setup.index('alertmanager-replicas.yaml') > setup.index('kubectl apply -f kube-prometheus/manifests/')
    for name in ('kwok-controller-resources.yaml', 'prometheus-resources.yaml'):
        assert 'limits' not in yaml.safe_load((CONFIG / name).read_text())['spec'].__repr__()
