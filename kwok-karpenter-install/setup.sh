#!/bin/bash
set -e -o pipefail

# Validate before any setup command, including direct invocation.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
speed_args=(--speed-factor="${KLUE_SPEED_FACTOR:-1}")
[[ ${KLUE_HPA:-} == "hpa-on" ]] && speed_args+=(--hpa)
python3 "$SCRIPT_DIR/../src/experiment_clock.py" "${speed_args[@]}" || exit $?
if [[ -n ${KLUE_KWOK_WORKERS_CONFIG:-} ]]; then
    python3 "$SCRIPT_DIR/../src/kwok_config.py" validate --workers-config "$KLUE_KWOK_WORKERS_CONFIG" || exit $?
fi

# Synchronous phase journal: the caller imports it after wait, including on failure.
# Direct setup invocation without a report keeps its original behavior.
measure() {
    [[ -z ${KLUE_SETUP_MEASUREMENTS:-} ]] && return 0
    python3 "$SCRIPT_DIR/../src/run_report.py" measurement \
        --measurements "$KLUE_SETUP_MEASUREMENTS" --phase "$1" --event "$2" --exit-code "${3:-0}"
}
CURRENT_PHASE=""
setup_phase() {
    if [[ -n $CURRENT_PHASE ]]; then
        measure "$CURRENT_PHASE" end
    fi
    CURRENT_PHASE="$1"
    measure "$CURRENT_PHASE" begin
}
finish_measurement() {
    local code=$?
    trap - EXIT
    if [[ -n $CURRENT_PHASE ]]; then
        measure "$CURRENT_PHASE" end "$code"
    fi
    exit "$code"
}
trap finish_measurement EXIT
setup_phase install_tools

go install github.com/google/ko@latest
export PATH=$PATH:~/go/bin

source ~/.bashrc || true
# source ~/.zshrc

if [ $# -lt 1 ]; then
	echo "Uso: $0 <karpenter-on/karpenter-off>"
	exit 1
fi

KARPENTER="$1"

setup_phase install_monitoring

# Setup Prometheus and Grafana

kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -

kubectl apply --server-side -f kube-prometheus/manifests/setup
kubectl wait \
	--for condition=Established \
	--all CustomResourceDefinition \
	--namespace=monitoring
# Repair last-applied metadata left by older setups that applied the live
# ServiceMonitor. Otherwise the base manifest tries to clear resourceVersion.
KSM_MANIFEST="$SCRIPT_DIR/kube-prometheus/manifests/kubeStateMetrics-serviceMonitor.yaml"
KSM_EXISTING=$(kubectl -n monitoring get servicemonitor kube-state-metrics --ignore-not-found -o name)
if [[ -n $KSM_EXISTING ]]; then
    kubectl apply set-last-applied -f "$KSM_MANIFEST" --create-annotation=true
fi
kubectl apply -f kube-prometheus/manifests/
# Release defaults throttle the main metrics proxy on large traces. Reapply
# our CPU overlay after the manifests so subsequent setup runs retain it.
kubectl -n monitoring patch deployment kube-state-metrics --type=strategic \
    --patch-file "$SCRIPT_DIR/configuration-files/kube-state-metrics-resources.yaml"
# Prometheus scrapes compete for CPU during accelerated instants.
kubectl -n monitoring patch prometheus k8s --type=merge \
    --patch-file "$SCRIPT_DIR/configuration-files/prometheus-resources.yaml" || exit $?
# Main metrics endpoint only; preserve the installed monitor's other fields.
KSM_OVERLAY=$(mktemp) || exit $?
if ! kubectl -n monitoring get servicemonitor kube-state-metrics -o json > "$KSM_OVERLAY"; then
    rm -f "$KSM_OVERLAY"
    exit 1
fi
python3 "$SCRIPT_DIR/../src/kwok_config.py" ksm --speed-factor="${KLUE_SPEED_FACTOR:-1}" < "$KSM_OVERLAY" > "$KSM_OVERLAY.patched" || exit $?
kubectl -n monitoring patch servicemonitor kube-state-metrics --type=merge \
    --patch-file "$KSM_OVERLAY.patched" || exit $?
rm -f "$KSM_OVERLAY" "$KSM_OVERLAY.patched"

setup_phase registry_login
docker login

if [ "$KARPENTER" = "karpenter-on" ]; then
	setup_phase install_karpenter
	cd karpenter-code

	make toolchain
	make build
	make install-kwok
	make apply
	make gen_instance_types

	cd ..

	kubectl apply -f configuration-files/karpenter-servicemonitor.yml
fi

setup_phase install_kwok
./install-kwok.sh || exit $?

# HPA decisions follow the controller sync period, its stabilization windows
# and the metrics-server resolution. Scale them by the speed factor; at 1x this
# restores the defaults and changes nothing on a fresh cluster.
HPA_TIMING="$SCRIPT_DIR/../src/hpa_timing.py"
CONTROLLER_MANIFEST=/etc/kubernetes/manifests/kube-controller-manager.yaml
HPA_TIMEOUT_SECONDS=180
# Bound each poll so a hung request cannot stretch the total wait.
POLL=(--request-timeout=10s)

controller_running_desired() {
    # Ready, started after the switch (whole seconds, as the API reports it)
    # and running the desired flags.
    local switched_seconds=$1 pod started
    for pod in $(kubectl "${POLL[@]}" -n kube-system get pods -l component=kube-controller-manager -o name 2>/dev/null); do
        [[ $(kubectl "${POLL[@]}" -n kube-system get "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null) == True ]] || continue
        started=$(kubectl "${POLL[@]}" -n kube-system get "$pod" \
            -o jsonpath='{.status.containerStatuses[?(@.name=="kube-controller-manager")].state.running.startedAt}' 2>/dev/null) || continue
        [[ -n $started ]] || continue
        started=$(date -d "$started" +%s 2>/dev/null) || continue
        (( started >= switched_seconds )) || continue
        # The pod spec passes through the same transformation: exit 0 means no change is pending.
        kubectl "${POLL[@]}" -n kube-system get "$pod" -o json 2>/dev/null |
            python3 "$HPA_TIMING" controller-manager --speed-factor="${KLUE_SPEED_FACTOR:-1}" > /dev/null 2>&1 && return 0
    done
    return 1
}

controller_new_leader() {
    local previous=$1 switched=$2 holder renew renewed
    holder=$(kubectl "${POLL[@]}" -n kube-system get lease kube-controller-manager -o jsonpath='{.spec.holderIdentity}' 2>/dev/null) || return 1
    renew=$(kubectl "${POLL[@]}" -n kube-system get lease kube-controller-manager -o jsonpath='{.spec.renewTime}' 2>/dev/null) || return 1
    [[ -n $holder && $holder != "$previous" && -n $renew ]] || return 1
    renewed=$(date -d "$renew" +%s%N 2>/dev/null) || return 1
    (( renewed > switched ))
}

configure_controller_manager() {
    local work=$1 code=0 previous switched deadline election=true
    minikube ssh -- sudo cat "$CONTROLLER_MANIFEST" < /dev/null > "$work/controller.yaml" || return $?
    python3 "$HPA_TIMING" controller-manager --speed-factor="${KLUE_SPEED_FACTOR:-1}" \
        < "$work/controller.yaml" > "$work/controller.desired.yaml" || code=$?
    if [[ $code -eq 0 ]]; then
        echo "kube-controller-manager HPA flags already match."
        return 0
    elif [[ $code -ne 10 ]]; then
        return "$code"
    fi
    # minikube disables leader election; then there is no Lease to watch.
    grep -q -- '--leader-elect=false' "$work/controller.desired.yaml" && election=false
    previous=$(kubectl -n kube-system get lease kube-controller-manager --ignore-not-found \
        -o jsonpath='{.spec.holderIdentity}') || return $?
    switched=$(date +%s%N)
    # Stage outside the manifests directory: kubelet runs every file there as a static pod.
    minikube cp "$work/controller.desired.yaml" /tmp/klue-kube-controller-manager.yaml || return $?
    minikube ssh -- sudo install -m 0600 -o root -g root \
        /tmp/klue-kube-controller-manager.yaml "$CONTROLLER_MANIFEST" < /dev/null || return $?
    echo "Restarting kube-controller-manager with the HPA flags for speed factor ${KLUE_SPEED_FACTOR:-1}..."
    # With leader election, Ready alone does not prove the restarted controller is the leader.
    deadline=$((SECONDS + HPA_TIMEOUT_SECONDS))
    while (( SECONDS < deadline )); do
        if controller_running_desired "$((switched / 1000000000))" &&
            { [[ $election == false ]] || controller_new_leader "$previous" "$switched"; }; then
            echo "kube-controller-manager is running the new HPA flags."
            return 0
        fi
        sleep 2
    done
    echo "kube-controller-manager did not restart with the new HPA flags within ${HPA_TIMEOUT_SECONDS}s"
    return 1
}

configure_metrics_server() {
    local work=$1 code=0
    kubectl -n kube-system get deployment metrics-server -o json > "$work/metrics-server.json" || return $?
    python3 "$HPA_TIMING" metrics-server --speed-factor="${KLUE_SPEED_FACTOR:-1}" \
        < "$work/metrics-server.json" > "$work/metrics-server.patch.json" || code=$?
    if [[ $code -eq 0 ]]; then
        echo "metrics-server resolution already matches."
        return 0
    elif [[ $code -ne 10 ]]; then
        return "$code"
    fi
    kubectl -n kube-system patch deployment metrics-server --type=strategic \
        --patch-file "$work/metrics-server.patch.json" || return $?
    kubectl -n kube-system rollout status deployment/metrics-server --timeout="${HPA_TIMEOUT_SECONDS}s"
}

if [[ ${KLUE_HPA:-} == "hpa-on" ]]; then
    setup_phase configure_hpa_timing
    HPA_WORK=$(mktemp -d) || exit $?
    configure_controller_manager "$HPA_WORK" || { rm -rf "$HPA_WORK"; exit 1; }
    configure_metrics_server "$HPA_WORK" || { rm -rf "$HPA_WORK"; exit 1; }
    rm -rf "$HPA_WORK"
fi

# The operator creates this pod asynchronously, especially on a fresh cluster.
# A get before creation exits under set -e; wait for creation and then readiness.
setup_phase prometheus_ready
echo "Waiting for Prometheus to be created and ready..."
kubectl -n monitoring wait --for=create pod/prometheus-k8s-0 --timeout=300s
kubectl -n monitoring wait --for=condition=Ready pod/prometheus-k8s-0 --timeout=300s

echo "Prometheus is ready."

# -----------------------------
# Grafana configuration
# -----------------------------

setup_phase configure_grafana
echo "▶ Detecting Minikube IP"
MINIKUBE_IP=$(minikube ip)

if [ -z "$MINIKUBE_IP" ]; then
  echo "❌ Failed to get Minikube IP"
  exit 1
fi

export MINIKUBE_IP
echo "▶ Minikube IP: $MINIKUBE_IP"

echo "▶ Applying Grafana ConfigMap"
envsubst < configuration-files/grafana/grafana-configmap.yml | kubectl apply -f -

echo "▶ Applying Grafana NodePort Service"
kubectl apply -f configuration-files/grafana/grafana-service-nodeport.yml

echo "▶ Restarting Grafana"
kubectl -n monitoring rollout restart deployment grafana

kubectl -n monitoring wait \
  --for=condition=available \
  deployment/grafana \
  --timeout=180s

echo ""
echo "✅ Grafana is ready!"
echo "👉 Open: http://${MINIKUBE_IP}:32000"

# -----------------------------
# VPA configuration
# -----------------------------

setup_phase install_vpa
chmod +x setup-vpa.sh

./setup-vpa.sh # to use vpa, you need to apply an .yaml manifest with VPA configuration, e.g. vpa.yaml

kubectl rollout status deployment/vpa-admission-controller -n kube-system
kubectl rollout status deployment/vpa-recommender -n kube-system
kubectl rollout status deployment/vpa-updater -n kube-system
