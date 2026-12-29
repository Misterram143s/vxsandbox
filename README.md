# vxsandbox

A warm pool of virtax machines that hands one to each task.

`vxsandbox` prepares one machine from an image, captures it as a point, and keeps
a pool of clones ready. A task takes a clone, runs its command, and gives it
back, which removes the machine and its disk. A task starts warm instead of
cold, and nothing leaks: what a task used is gone when it ends, and what an
earlier run left behind is removed on start.

Built on [virtax](https://virtax.dev) for the virtax Holiday Hackathon,
21 December 2026 to 2 January 2027. All of this repository is new work from the
hackathon period.

## Why virtax for this

A sandbox service is only useful if a task starts in well under a second and
costs almost nothing while it waits. That is what virtax's primitives give:

- **A point is a snapshot with memory.** Capture the prepared machine once, and
  every clone starts from that memory, already booted.
- **Clones are copy-on-write**, in memory and on disk. A hundred idle clones
  cost the disk of one until they write.
- **Egress is per device and enforced with eBPF.** A clone reaches what its
  rules allow, and nothing else, and the rules are on the machine itself rather
  than on a proxy in front of it.
- **Disks outlive machines.** A clone's disk is its own copy, so removing the
  machine leaves nothing behind but that copy, which is removed with it.

## How it works

```
                 once, at start                        per task
  image ──▶ base machine ──capture──▶ point ──▶ clone (copy of the boot disk
                 │                     │          + the point's memory)
                 └── removed ──────────┘               │
                                                       ├─ run the command (exec)
  the point and its disk stay, so a restart            ├─ return stdout, stderr, exit
  reuses the template                                  └─ removed with its disk
```

1. **Template.** A disk from the image, a machine from that disk, a point
   captured from the machine, and the machine removed. The point is pinned, so a
   clone starts warm on whichever worker the cluster picks. On a restart the
   service looks for the point it made last time, by label, and reuses it.
2. **Pool.** Each warm slot is a copy of the template's boot disk and a machine
   started from the point with that copy, on a network of the cluster's own,
   with the egress policy. A slot is refilled as soon as one is leased.
3. **Task.** A clone is leased, the command runs through the API's exec, and the
   clone is removed with its disk. The output, the exit code and the timings go
   back to the caller.
4. **Cleanup.** Machines carrying this service's labels are removed on start,
   which is what a crash leaves behind. A clone that cannot be removed is
   logged, not lost.

## What is new here

Everything in this repository: the Go client for the control API (the virtax
protos are vendored from the release, see `proto/`), the pool and template
logic, the HTTP API, the fake control plane the tests run against, and the live
and demo scripts.

## Requirements

- A virtax cluster (one server is enough: see
  [Try virtax on one server](https://docs.virtax.dev/setup/install/one-server)).
- `VIRTAX_API` and `VIRTAX_API_KEY`: the API address and a key from
  `vx key create`. Inside the cluster's network the address is a control node's,
  such as `10.0.0.10`, and no TLS is used; from outside it is the cluster's own
  name with `https://`.
- An OCI image the cluster can pull, such as `docker.io/library/busybox:1.37`.

## Run it

```bash
go build -o vxsandbox ./cmd/vxsandbox

export VIRTAX_API=10.0.0.10
export VIRTAX_API_KEY="$(cat .virtax-state/api-key)"

./vxsandbox -pool 4 -image docker.io/library/busybox:1.37 -listen :8080
```

The service builds the template, fills the pool and then serves:

```bash
curl -s localhost:8080/v1/tasks \
  -d '{"command":["sh","-c","echo hello from a clone"]}'
```

```json
{"exit":0,"stdout":"hello from a clone\n","stderr":"","clone":"mch_4e2d81f6a09c4b37d512",
 "waited_ms":0,"exec_ms":31,"total_ms":36}
```

Flags, each also an environment variable:

| Flag | Environment | Default | What it does |
| --- | --- | --- | --- |
| `-api` | `VIRTAX_API` | | The cluster's API: a control node's address, or a name with `https://` |
| `-key` | `VIRTAX_API_KEY` | | The API key |
| `-ca` | `VIRTAX_CA` | | The cluster's own certificate authority, for a name it serves itself |
| `-listen` | `LISTEN` | `:8080` | Where the service listens |
| `-image` | `IMAGE` | `docker.io/library/busybox:1.37` | The image the template boots from |
| `-pool` | `POOL` | `4` | How many clones to keep warm |
| `-cpus` | `CPUS` | `1` | Processors per clone |
| `-memory` | `MEMORY` | `512MiB` | Memory per clone |
| `-network` | `NETWORK` | `vxsandbox` | The cluster network the clones join, made if absent |
| `-egress` | `EGRESS` | `off` | `off`, `open`, or `allow=CIDR[:port],...` |
| `-prefix` | `PREFIX` | `vxsb` | The start of every name the service gives |
| `-boot-timeout` | `BOOT_TIMEOUT` | `2m` | How long a machine may take to run |
| `-task-timeout` | `TASK_TIMEOUT` | `30s` | The default limit for one command |

## The HTTP API

| Call | What it does |
| --- | --- |
| `POST /v1/tasks` | `{"command":["sh","-c","..."],"timeout_seconds":30}` runs a command in a clone and answers `{exit, signal, stdout, stderr, clone, waited_ms, exec_ms, total_ms}` |
| `GET /v1/pool` | The pool's size, how many clones are ready, the template's point and disk, and the counters |
| `GET /metrics` | Prometheus text: `vxsandbox_pool_size`, `vxsandbox_pool_ready`, `vxsandbox_clones_started`, `vxsandbox_tasks_total{result}`, `vxsandbox_clone_start_seconds`, `vxsandbox_task_exec_seconds`, `vxsandbox_task_wait_seconds` |
| `GET /healthz` | `{"ok":true}` |

## Egress

virtax lets a machine's traffic through when no rule matches it. An allow list
without a deny after it is therefore not an allow list: the traffic no rule
names still leaves. So `-egress` builds the deny itself:

- `off` (the default): rules that deny `0.0.0.0/0` and `::/0`. A clone reaches
  nothing outside its network.
- `open`: everything.
- `allow=1.1.1.1/32:443,10.0.0.0/8`: an allow for each entry, then the same two
  deny catch-alls. Only what is named leaves.

## Tests

The tests run against a fake control plane (`internal/fake`), which answers the
same gRPC services the cluster does, in memory: disks become ready after a
moment, machines boot after a moment, points are captured from running
machines, and exec answers a small shell. It is not a simulator of virtax; it
has the shape of the API so the service's own logic is tested without a cluster.

```bash
go test ./...
```

What they cover: tasks run in clones and the clones and their disks go
afterwards; the pool refills; the template point is reused across restarts
instead of capturing a second one; machines an earlier run left are removed;
`off` becomes the deny catch-alls and `open` becomes everything; an exit code
comes back; the metrics and pool endpoints answer; a task without a command is
refused.

A live run against a real cluster is one script:

```bash
VIRTAX_API=10.0.0.10 VIRTAX_API_KEY=... ./scripts/live.sh
```

## Limits, and what I would do next

- One task's command runs in a clone that is then removed. A pool that keeps
  clones for a tenant, with a lease timeout and a per-tenant quota, is the next
  step.
- Clones are sized when the service starts; there is one shape per service.
- The template is one image. Several templates, chosen per task, is the natural
  next feature, and points make it cheap.
- A task's output is held in memory until it ends. Streaming it as it is written
  is the next change.
- There is no authentication in front of the HTTP API. It belongs on the
  cluster's own network, behind whatever authenticates callers.

## Licence

Apache-2.0. See `LICENSE`.

The protos under `proto/` are copied from the virtax 0.1.26 npm package
(`npm pack virtax@0.1.26`), which carries the same Apache-2.0 licence as the
SDKs, the CLI and the API. The Go packages under `internal/api` are generated
from them with `protoc` and `protoc-gen-go`, and `scripts/protos.sh` does it
again.
