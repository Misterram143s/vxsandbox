#!/bin/sh
# A live run against a real cluster.
#
#   VIRTAX_API=10.0.0.10 VIRTAX_API_KEY=... ./scripts/live.sh
#
# It builds the service, starts it, waits for the pool, runs a few tasks, shows
# the pool and the metrics, stops it, and then checks with vx that nothing is
# left behind.
set -eu

cd "$(dirname "$0")/.."

: "${VIRTAX_API:?set VIRTAX_API to the cluster's API, such as 10.0.0.10}"
: "${VIRTAX_API_KEY:?set VIRTAX_API_KEY to a key from vx key create}"

POOL=${POOL:-3}
TASKS=${TASKS:-5}
LISTEN=${LISTEN:-127.0.0.1:8080}

echo "== build"
go build -o vxsandbox ./cmd/vxsandbox

echo "== start the service with a pool of $POOL"
./vxsandbox -pool "$POOL" -listen "$LISTEN" > vxsandbox.log 2>&1 &
SERVICE=$!
trap 'kill $SERVICE 2>/dev/null || true' EXIT

for _ in $(seq 1 120); do
	if curl -fsS "http://$LISTEN/healthz" >/dev/null 2>&1; then
		break
	fi
	sleep 1
done

echo "== wait for the pool to be warm"
for _ in $(seq 1 120); do
	ready=$(curl -fsS "http://$LISTEN/v1/pool" | sed -n 's/.*"ready":\([0-9]*\).*/\1/p')
	[ "${ready:-0}" -ge "$POOL" ] && break
	sleep 1
done
curl -fsS "http://$LISTEN/v1/pool"; echo

echo "== run $TASKS tasks at once"
i=0
while [ $i -lt "$TASKS" ]; do
	i=$((i + 1))
	curl -fsS "http://$LISTEN/v1/tasks" \
		-d "{\"command\":[\"sh\",\"-c\",\"echo task $i\"]}" &
done
wait

echo
echo "== a task that fails"
curl -fsS "http://$LISTEN/v1/tasks" -d '{"command":["sh","-c","exit 3"]}'; echo

echo
echo "== the pool and the metrics"
curl -fsS "http://$LISTEN/v1/pool"; echo
curl -fsS "http://$LISTEN/metrics" | grep -v '^#'

echo
echo "== stop the service, which removes the pool"
kill "$SERVICE"
wait "$SERVICE" 2>/dev/null || true
trap - EXIT

if command -v vx >/dev/null 2>&1; then
	echo "== what the cluster still has with our names"
	vx machine list --json | jq -r '.[] | select(.name | startswith("vxsb")) | .name' || true
	echo "(nothing above is what we want)"
fi

echo "== the service's log"
tail -20 vxsandbox.log
