#!/bin/bash
# The demo the video records: a cold start for contrast, the template and the
# pool, twelve tasks at once, the metrics, and nothing left behind.
#
#   VIRTAX_API=10.0.0.10 VIRTAX_API_KEY=... ./scripts/demo.sh
#
# Record it with: asciinema rec -c ./scripts/demo.sh demo.cast
set -u

: "${VIRTAX_API:?set VIRTAX_API}"
: "${VIRTAX_API_KEY:?set VIRTAX_API_KEY}"

BIN=${BIN:-/tmp/vxsandbox}
POOL=${POOL:-8}
TASKS=${TASKS:-12}
LISTEN=${LISTEN:-127.0.0.1:8080}

go build -o "$BIN" ./cmd/vxsandbox

say() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }

say "the cluster"
vx node list

say "a cold start, for contrast: a machine from an image, booted"
start=$(date +%s%N)
COLD_DISK=$(vx disk from-image docker.io/library/busybox:1.37 --name demo-cold --json | jq -r .id)
vx disk wait "$COLD_DISK" >/dev/null
NET=$(vx network list --json | jq -r '.networks[0].id')
COLD=$(vx machine create "$COLD_DISK" --name demo-cold --net "eth0=$NET" --json -- sleep 3600 | jq -r .id)
vx machine wait "$COLD" running >/dev/null
echo "cold: $(( ($(date +%s%N) - start) / 1000000 )) ms from nothing to a running machine"
vx machine remove "$COLD" >/dev/null 2>&1
vx disk remove "$COLD_DISK" >/dev/null 2>&1

say "vxsandbox: one machine prepared, captured as a point, cloned into a pool"
pkill -x vxsandbox 2>/dev/null
sleep 1
for m in $(vx machine list --json | jq -r '.machines[].id'); do vx machine stop "$m" --force >/dev/null 2>&1; done
sleep 1
for m in $(vx machine list --json | jq -r '.machines[].id'); do vx machine remove "$m" >/dev/null 2>&1; done
for p in $(vx point list --json | jq -r '.points[].id'); do vx point remove "$p" >/dev/null 2>&1; done
for d in $(vx disk list --json | jq -r '.disks[].id'); do vx disk remove "$d" >/dev/null 2>&1; done

setsid nohup "$BIN" -pool "$POOL" -image docker.io/library/busybox:1.37 -listen "$LISTEN" > /tmp/demo.log 2>&1 < /dev/null &
for _ in $(seq 1 90); do
	ready=$(curl -fsS "http://$LISTEN/v1/pool" 2>/dev/null | jq -r '.ready' 2>/dev/null || echo 0)
	[ "${ready:-0}" -ge "$POOL" ] && break
	sleep 1
done
tail -3 /tmp/demo.log
curl -fsS "http://$LISTEN/v1/pool" | jq '{ready, live, clones_made, template}'

say "the pool: $POOL clones, ready before any task asks"
vx machine list

say "$TASKS tasks at once"
: > /tmp/demo-tasks.json
pids=""
for i in $(seq 1 "$TASKS"); do
	(
		curl -fsS "http://$LISTEN/v1/tasks" \
			-d "{\"command\":[\"sh\",\"-c\",\"echo task $i from \$(hostname)\"]}" |
			jq -c ". + {task: $i}" >> /tmp/demo-tasks.json
	) &
	pids="$pids $!"
done
wait $pids
jq -s -r 'sort_by(.task)[] | "task \(.task): waited \(.waited_ms) ms, ran \(.exec_ms) ms, \(.stdout | rtrimstr("\n"))"' /tmp/demo-tasks.json | head -8
echo "..."
jq -s -r '"in all: \(length) tasks, wait mean \(map(.waited_ms) | add / length) ms, run mean \(map(.exec_ms) | add / length) ms"' /tmp/demo-tasks.json

say "the pool is warm again"
for _ in $(seq 1 90); do
	ready=$(curl -fsS "http://$LISTEN/v1/pool" 2>/dev/null | jq -r '.ready' 2>/dev/null || echo 0)
	[ "${ready:-0}" -ge "$POOL" ] && break
	sleep 1
done
curl -fsS "http://$LISTEN/v1/pool" | jq '{ready, live, clones_made, tasks_run, tasks_failed}'

say "the metrics"
curl -fsS "http://$LISTEN/metrics" | grep -v '^#'

say "what the cluster has while the pool runs"
vx machine list

say "stop the service: the pool goes with it"
pkill -x vxsandbox 2>/dev/null
sleep 4
vx machine list
vx point list

say "done"
