# How vxsandbox is put together

## The four primitives, and what each is for here

| Primitive | Here |
| --- | --- |
| **Disk** | The template's boot disk, made from an OCI image, and one copy-on-write copy of it per clone. |
| **Machine** | The template machine, which is removed once captured; one machine per warm clone. |
| **Point** | The template: the prepared machine's memory and disks at one instant. Every clone starts from it, which is what makes a clone warm. |
| **Network** | One network of the cluster's own. A clone joins it with a net device whose egress is the policy. |

## The life of a clone

```
  wanted ──▶ copy the template's boot disk ──▶ create the machine from the point
                                                      │
                                              wait until it runs
                                                      │
   leased ◀──────────── the pool ─────────────────────┘
     │
     ├─ exec the command (Inside/Exec, streaming)
     └─ stop, remove the machine, remove the disk ──▶ the slot is filled again
```

A clone exists between two API calls and its lease. Nothing about it is kept in
the service's memory that cannot be rebuilt from the cluster: the labels on the
machine and the disk are the record, and `removeLeftovers` reconciles from them
on start. That is why a service that is killed mid-task leaks nothing for longer
than the next start.

## What happens when something fails

| Failure | What the service does |
| --- | --- |
| The template machine does not run | It is removed and the error is returned: the service does not start with no template. |
| A clone's disk is copied but the machine does not start | The disk is removed and the slot is tried again with a backoff of up to 30 seconds. |
| A clone's machine starts but never runs | It is destroyed with its disk, and the slot is tried again. |
| A task's command fails | The exit code and the stderr go back to the caller; the clone is still removed. |
| Removing a clone fails | It is logged with the machine id, the slot is still filled, and the next start removes it by its labels. |
| The cluster refuses a call | The error goes back to the caller for a task, and to the log for a slot. |

## Egress: why the deny is written out

virtax's rule matching is default-allow: traffic no rule matches leaves. So an
"allow list" of allow rules is not one, and a service that shipped only allow
rules would report a lockdown it does not have. `off` is therefore two deny
rules for `0.0.0.0/0` and `::/0`, and `allow=...` appends the same two after the
allows. This is the one place where a policy is written as data rather than
trusted, and it is the reason the tests assert the deny rules rather than the
absence of allow rules.

## The fake control plane

`internal/fake` answers `virtax.control.machine.Machine`, `Disk`, `Point`,
`Network` and `Inside` in memory. It is deliberately not a simulator: disks
become ready after a moment, a machine's phase turns to running after a moment,
a point is the machine's shape and its boot disk, and exec answers a small
shell (`echo`, `sleep`, `exit`, `fail`). What it gives the tests is the shape of
the API, so the pool, the template, the cleanup, the egress and the error paths
are tested without a cluster, and a live run only has to confirm what the tests
already cover.

It also refuses what the cluster refuses, where that matters to the service: a
machine name used twice, a disk in use by a machine, a disk a point holds, a
capture of a machine that is not running, an exec in a machine that is not
running.

## What is not here, on purpose

- No guest services and no custom images: a clone runs the image the operator
  gave, and a task is a command. That keeps the entry to the documented API.
- No authentication in front of the HTTP API. It belongs on the cluster's own
  network, behind whatever authenticates callers.
- One shape, one image, one pool per service. Points make several templates
  cheap, which is the next step rather than a claim here.
