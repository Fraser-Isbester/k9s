#!/usr/bin/env bash
# Spins up N local kind clusters with a small, deliberately drifting workload,
# for trying k9s in fleet mode.
#
#   hack/fleet-kind.sh up [N]     # default 3; contexts kind-fleet-1..N
#   hack/fleet-kind.sh down [N]
set -euo pipefail

cmd="${1:-up}"
n="${2:-3}"

for bin in kind kubectl; do
  command -v "$bin" >/dev/null || { echo "$bin is required" >&2; exit 1; }
done

case "$cmd" in
  up)
    for i in $(seq 1 "$n"); do
      name="fleet-$i"
      kind get clusters 2>/dev/null | grep -qx "$name" || kind create cluster --name "$name" --wait 90s
      ctx="kind-$name"
      kubectl --context "$ctx" create namespace demo --dry-run=client -o yaml | kubectl --context "$ctx" apply -f -
      # Same workload everywhere; the last cluster drifts in image and replicas.
      image="nginx:1.27"; replicas=2
      if [ "$i" -eq "$n" ] && [ "$n" -gt 1 ]; then image="nginx:1.26"; replicas=3; fi
      kubectl --context "$ctx" -n demo create deployment web --image="$image" --replicas="$replicas" \
        --dry-run=client -o yaml | kubectl --context "$ctx" apply -f -
      # Present on the first cluster only, to show up as missing elsewhere.
      if [ "$i" -eq 1 ]; then
        kubectl --context "$ctx" -n demo create deployment only-here --image=nginx:1.27 \
          --dry-run=client -o yaml | kubectl --context "$ctx" apply -f -
      fi
    done
    ctxs="$(seq -f 'kind-fleet-%g' -s, 1 "$n")"
    echo
    echo "Run: k9s --contexts ${ctxs%,}"
    ;;
  down)
    for i in $(seq 1 "$n"); do kind delete cluster --name "fleet-$i"; done
    ;;
  *)
    echo "usage: $0 up|down [N]" >&2; exit 1
    ;;
esac
