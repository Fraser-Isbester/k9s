#!/usr/bin/env bash
# Fake GPUs on kind, for trying the GPU views of k9s without a GPU.
#
#   hack/gpu-kind.sh up [N]           # kind clusters gpu-1..N (default 2). All but the
#                                     # last get 2 nodes of 4 fake GPUs; the last has none,
#                                     # for a fleet where only some members have GPUs.
#   hack/gpu-kind.sh install CONTEXT  # add the fake GPUs to the nodes of an existing cluster
#   hack/gpu-kind.sh load CONTEXT NS/DEPLOY busy|wave|idle|hot   # change how busy its GPUs are
#   hack/gpu-kind.sh down [N]
#
# The nodes advertise nvidia.com/gpu, a DCGM-like exporter serves DCGM_FI_DEV_*
# for the pods that hold them, and a Prometheus at monitoring/prometheus-operated
# scrapes it (and cAdvisor). See hack/gpu-kind/exporter.py for the loads.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
gpus="${GPUS_PER_NODE:-4}"
cmd="${1:-up}"

for bin in kind kubectl; do
  command -v "$bin" >/dev/null || { echo "$bin is required" >&2; exit 1; }
done

# install CONTEXT [workloads]: the workers get the GPUs, or every node when
# there are no workers (a one-node kind cluster).
install() {
  local ctx="$1" with_workloads="${2:-yes}" k nodes node
  k=(kubectl --context "$ctx")
  nodes="$("${k[@]}" get nodes -l '!node-role.kubernetes.io/control-plane' -o name)"
  [ -n "$nodes" ] || nodes="$("${k[@]}" get nodes -o name)"
  for node in $nodes; do
    "${k[@]}" patch "$node" --subresource=status --type=merge \
      -p "{\"status\":{\"capacity\":{\"nvidia.com/gpu\":\"$gpus\"}}}" >/dev/null
    "${k[@]}" label --overwrite "$node" nvidia.com/gpu.present=true \
      nvidia.com/gpu.product=NVIDIA-A100-SXM4-40GB nvidia.com/gpu.count="$gpus" >/dev/null
    echo "$ctx: $node advertises $gpus nvidia.com/gpu"
  done
  "${k[@]}" create namespace gpu-operator --dry-run=client -o yaml | "${k[@]}" apply -f - >/dev/null
  "${k[@]}" -n gpu-operator create configmap fake-dcgm-exporter --from-file="$here/gpu-kind/exporter.py" \
    --dry-run=client -o yaml | "${k[@]}" apply -f - >/dev/null
  sed "s/__GPUS__/$gpus/" "$here/gpu-kind/stack.yaml" | "${k[@]}" apply -f - >/dev/null
  # The exporter reads its script at start: restart it on a change.
  "${k[@]}" -n gpu-operator rollout restart daemonset/nvidia-dcgm-exporter >/dev/null
  if [ "$with_workloads" = yes ]; then
    "${k[@]}" apply -f "$here/gpu-kind/workloads.yaml" >/dev/null
  fi
  "${k[@]}" -n monitoring rollout status deployment/prometheus --timeout=300s >/dev/null
  "${k[@]}" -n gpu-operator rollout status daemonset/nvidia-dcgm-exporter --timeout=300s >/dev/null
  echo "$ctx: fake GPU exporter and Prometheus are up"
}

config() {
  echo
  echo "Add to k9s's config.yaml (k9s info shows where it is):"
  echo
  echo "k9s:"
  echo "  metrics:"
  echo "    sources:"
  echo "      fake-gpu:"
  echo "        type: prometheus"
  echo "        service: {namespace: monitoring, name: prometheus-operated, port: 9090, scheme: http}"
  echo "    contexts:"
  for c in "$@"; do echo "      $c: {source: fake-gpu}"; done
  echo "    gpu:"
  echo "      idle: {window: 2m}   # the default 10m is long to wait for"
}

case "$cmd" in
  up)
    n="${2:-2}"
    gpu_ctxs=()
    for i in $(seq 1 "$n"); do
      name="gpu-$i"
      with_gpus=yes
      if [ "$i" -eq "$n" ] && [ "$n" -gt 1 ]; then with_gpus=no; fi
      if kind get clusters 2>/dev/null | grep -qx "$name"; then
        # A cluster left by an earlier run with another N has the wrong shape:
        # 3 nodes with GPUs, 1 node without. Say so rather than build on it.
        want=1
        [ "$with_gpus" = yes ] && want=3
        have="$(kubectl --context "kind-$name" get nodes -o name | wc -l | tr -d ' ')"
        if [ "$have" != "$want" ]; then
          echo "kind-$name has $have nodes, but with 'up $n' it should have $want." >&2
          echo "Remove it (kind delete cluster --name $name) and run 'up $n' again." >&2
          exit 1
        fi
        if [ "$with_gpus" = no ] && kubectl --context "kind-$name" get nodes -l nvidia.com/gpu.present=true -o name | grep -q .; then
          echo "kind-$name has fake GPUs, but with 'up $n' it should have none." >&2
          echo "Remove it (kind delete cluster --name $name) and run 'up $n' again." >&2
          exit 1
        fi
      else
        if [ "$with_gpus" = yes ]; then
          printf 'kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n- role: control-plane\n- role: worker\n- role: worker\n' |
            kind create cluster --name "$name" --wait 120s --config -
        else
          kind create cluster --name "$name" --wait 120s
        fi
      fi
      if [ "$with_gpus" = yes ]; then
        install "kind-$name"
        gpu_ctxs+=("kind-$name")
      fi
    done
    config "${gpu_ctxs[@]}"
    ctxs="$(seq -f 'kind-gpu-%g' -s, 1 "$n")"
    echo
    echo "Run: k9s --contexts ${ctxs%,}    then :gpu"
    ;;
  install)
    [ $# -ge 2 ] || { echo "usage: $0 install CONTEXT" >&2; exit 1; }
    install "$2"
    config "$2"
    ;;
  load)
    [ $# -eq 4 ] || { echo "usage: $0 load CONTEXT NS/DEPLOY busy|wave|idle|hot" >&2; exit 1; }
    ns="${3%%/*}"; deploy="${3#*/}"
    # The running pods are annotated, not the pod template: a change of the
    # template rolls the deployment, and a replacement that needs GPUs the old
    # pod still holds would never be scheduled. (A pod started later has the
    # load of the template.)
    sel="$(kubectl --context "$2" -n "$ns" get deployment "$deploy" \
      -o go-template='{{range $k, $v := .spec.selector.matchLabels}}{{$k}}={{$v}},{{end}}')"
    kubectl --context "$2" -n "$ns" annotate pods -l "${sel%,}" --overwrite "fake-gpu.k9s.io/load=$4"
    ;;
  down)
    n="${2:-2}"
    for i in $(seq 1 "$n"); do kind delete cluster --name "gpu-$i"; done
    ;;
  *)
    sed -n '2,13p' "$0" >&2; exit 1
    ;;
esac
