#!/bin/sh
# The demo the video records. It is the whole story in one run:
#
#   a cold start, for contrast; the template and a warm pool; twenty tasks at
#   once with their timings; the metrics; and nothing left behind.
#
#   VIRTAX_API=10.0.0.10 VIRTAX_API_KEY=... ./scripts/demo.sh
#
# Needs vx on the PATH for the cold-start comparison and the cleanup check.
set -eu

cd "$(dirname "$0")/.."

: "${VIRTAX_API:?set VIRTAX_API}"
: "${VIRTAX_API_KEY:?set VIRTAX_API_KEY}"

POOL=${POOL:-4}
TASKS=${TASKS:-20}
LISTEN=${LISTEN:-127.0.0.1:8080}
IMAGE=${IMAGE:-docker.io/library/busybox:1.37}

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

say "the cluster"
vx cluster version || true
vx node list || true

say "a cold start, for contrast: a machine from the image, booted"
start=$(date +%s%N)
COLD_DISK=$(vx disk from-image "$IMAGE" --name demo-cold --json | jq -r .id)
vx disk wait "$COLD_DISK" >/dev/null
COLD=$(vx machine create "$COLD_DISK" --name demo-cold --net "eth0=$(vx network list --json | jq -r '.[0].id')" --json -- sleep 3600 | jq -r .id)
vx machine wait "$COLD" running >/dev/null
cold_ms=$(( ($(date +%s%N) - start) / 1000000 ))
echo "cold: ${cold_ms} ms from nothing to a running machine"
vx machine stop "$COLD" >/dev/null || true
vx machine remove "$COLD" >/dev/null || true
vx disk remove "$COLD_DISK" >/dev/null || true

say "the service: one machine prepared, captured as a point, cloned into a pool of $POOL"
go build -o vxsandbox ./cmd/vxsandbox
./vxsandbox -pool "$POOL" -image "$IMAGE" -listen "$LISTEN" > vxsandbox.log 2>&1 &
SERVICE=$!
trap 'kill $SERVICE 2>/dev/null || true' EXIT

for _ in $(seq 1 180); do
	curl -fsS "http://$LISTEN/healthz" >/dev/null 2>&1 && break
	sleep 1
done
for _ in $(seq 1 180); do
	ready=$(curl -fsS "http://$LISTEN/v1/pool" | sed -n 's/.*"ready":\([0-9]*\).*/\1/p')
	[ "${ready:-0}" -ge "$POOL" ] && break
	sleep 1
done
cat vxsandbox.log
curl -fsS "http://$LISTEN/v1/pool" | jq .

say "$TASKS tasks at once"
: > /tmp/demo-tasks.json
i=0
while [ $i -lt "$TASKS" ]; do
	i=$((i + 1))
	(
		curl -fsS "http://$LISTEN/v1/tasks" \
			-d "{\"command\":[\"sh\",\"-c\",\"echo task $i from \$(hostname)\"]}" |
			jq -c ". + {task: $i}" >> /tmp/demo-tasks.json
	) &
done
wait

jq -s -r 'sort_by(.task)[] | "task \(.task): waited \(.waited_ms) ms, ran \(.exec_ms) ms, \(.stdout | rtrimstr("\n"))"' /tmp/demo-tasks.json
jq -s -r '"in all: \(length) tasks, wait mean \(map(.waited_ms) | add / length) ms, run mean \(map(.exec_ms) | add / length) ms"' /tmp/demo-tasks.json

say "the pool is warm again"
curl -fsS "http://$LISTEN/v1/pool" | jq '{ready, live, clones_made, tasks_run, tasks_failed, clone_start_seconds: null}'

say "the metrics"
curl -fsS "http://$LISTEN/metrics" | grep -v '^#'

say "what the cluster has, while the pool runs"
vx machine list --json | jq -r '.[] | select(.name | startswith("vxsb")) | "\(.name)  \(.phase)"'

say "stop the service: the pool goes with it"
kill "$SERVICE"
wait "$SERVICE" 2>/dev/null || true
trap - EXIT

vx machine list --json | jq -r '[.[] | select(.name | startswith("vxsb"))] | "machines left: \(length)"'
vx disk list --json | jq -r '[.[] | select(.name | startswith("vxsb-") and (.name | endswith("-boot")))] | "clone disks left: \(length)"'

say "done"
