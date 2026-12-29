# Inventory platform

The platform keeps an inventory of customers' cloud block volumes, and
optimizes some of them: an agent running on the customer's instance replaces
a volume with an array of member volumes sized to its data, while the
instance keeps running, and later resizes the array as the data changes.

This repository holds the platform's five services. They run against a
simulator of everything around them: the store, the queues, the customers'
cloud accounts and the agents. Your task is in [TICKET.md](TICKET.md).

The code was written quickly. It may contain bugs, in any service.

## Services

Every service runs two replicas in production. Replicas share nothing but
the infrastructure: no memory, no locks.

| service | runs on | what it does |
|---|---|---|
| discovery | `discovery-jobs`, one job per account every 10 minutes; `discovery-refresh` | Lists every volume in every region of the account, writes a record for each one, marks deleted the records of volumes that are gone, and keeps each managed volume's totals in step with its array. Between runs, refreshes one managed volume's array when the status writer asks. |
| connections | `connection-events` | Keeps a record of each agent's open connection, and moves the volumes of the agent's instance between `monitored` and `unmonitored` when it connects or disconnects. |
| optimizer | `optimizer-jobs`, one job per account about every 10 minutes | For accounts that have it on, picks up to `max_per_run` monitored volumes of at least `min_size_gib` and asks to optimize each; and asks to resize every managed volume whose data no longer fits its array well. |
| dispatcher | `actions` | Marks the volume `migrating` and posts the command to the agent on its instance. |
| statuswriter | `agent-reports` | Applies the agent's reports on an action: records the member volumes as soon as the agent reports them, then progress, then `managed` with the new array's totals (retiring the old array's members, and asking discovery to refresh the volume), or back to what it was if the action did not run. |

One writer outside this repository also touches the store: the utilization
collector, another team's pipeline, writes `last_utilization_at` and
`used_gib` once a minute on every volume an agent reports on. It writes them
directly and does not touch `updated_at`.
One reader outside this repository matters too: the billing export, another
team's pipeline, finds the volume records that changed by reading the
`(account, updated_at)` index, and bills each one it finds again. And the customers change their volumes in the cloud at any time
(create, delete, attach, detach), and install the agent on more of their
instances.

A managed volume's array is described in [model/model.go](model/model.go).
The agent builds the array a command describes, switches the volume to it,
and deletes the old array's members a little later. When an array runs low
on space between the optimizer's runs, the agent grows its members in place
on its own; it reports nothing about that.

A volume's statuses are documented in [model/model.go](model/model.go). In
short: `unmonitored`, `monitored` and `detached` follow the cloud and the
agents; `migrating` and `managed` belong to the action flow; `member` marks
volumes the platform created; `deleted` means gone.

## Infrastructure

The services reach the infrastructure only through the packages in
`infra/`. Their package documentation is the contract: read it.

| package | what it is |
|---|---|
| `infra/store` | Document store. Collections of documents keyed by (account, id). Conditional writes, bulk writes, projection, cursors. Charged per document examined and per byte returned; operations queue behind each other. |
| `infra/queue` | Message queues. At-least-once, visibility timeouts, duplicates; FIFO queues are ordered per group. |
| `infra/cloud` | The customers' cloud API. Paged, eventually consistent, and rate limited per account and region; the customer's own tools use the same limit. |
| `infra/agentapi` | Posts a command to an agent. A timeout means the command may or may not have arrived. |
| `infra/rt` | The runtime: goroutines, locks, the clock, logging. |

### Store indexes

| collection | indexes |
|---|---|
| volumes | (account, id), (account, status), (account, attached_to), (account, updated_at), (account, source_id) |
| connections | (account, id) |
| accounts | (account, id) |

### Queues

| queue | type | visibility timeout | producer | consumer |
|---|---|---|---|---|
| discovery-jobs | standard | 15 minutes | scheduler | discovery |
| optimizer-jobs | standard | 15 minutes | scheduler | optimizer |
| actions | standard | 1 minute | optimizer, statuswriter | dispatcher |
| agent-reports | FIFO, grouped by agent connection | 1 minute | agents | statuswriter |
| connection-events | standard | 1 minute | agents | connections |
| discovery-refresh | standard | 1 minute | statuswriter | discovery |

A job has 15 minutes. Once they pass, every infra call made for that job
fails with `rt.ErrJobTimeout`, and the job comes back on the queue.

## Building and running it

You need Go 1.26. Run everything from the repository root.

First build the simulator, once:

```
make build
```

This puts it in `bin/simserver`. Without make, run the same command
yourself:

```
go build -o bin/simserver ./sim/simserver          # macOS, Linux
go build -o bin\simserver.exe ./sim/simserver      # Windows
```

Then run the services against it:

```
go run ./cmd/sim                          # full world, 2 simulated hours, no faults
go run ./cmd/sim -world small -duration 30m
go run ./cmd/sim -faults all -seed 7      # with every fault
go run ./cmd/sim -h                       # every flag and fault
```

`cmd/sim` starts `bin/simserver` and runs your services against it, so a
change to `services/` needs no rebuild. Time is simulated, and a run is
deterministic: the same code and seed give the same run. Service logs go to
`sim.log`.

The default run is the happy path: the background load of a normal day
(customers using their share of the API rate limit, listings a few seconds
behind, an occasional agent reconnect, clocks within 50ms of each other).
Production is not always the happy path. `-faults` turns on the failures the
infrastructure contracts describe; `-faults store.errors=3` scales one.

The world: `acct-alpha` (400 volumes, 2 regions) and `acct-beta` (900
volumes, 4 regions); `-world full` adds `acct-big` (30,000 volumes, 9,000
instances, 17 regions).

After the traffic, the simulator runs 25 minutes with no faults and no
customer changes, then prints a report:

- **Jobs**: each account's job runs, how many finished in time, and how long they took.
- **Inventory compared with the cloud and the agents, at the end**: every record that disagrees with the truth.
- **Status changes written, by service**.
- **Managed volumes**: how many there are, the resizes run and the arrays agents grew, and how many volumes now have other IOPS or throughput than when they were optimized.
- **Infrastructure use, by service**: store calls, documents examined and returned, bytes, writes, store time and latency, cloud calls and throttles, queue calls and agent posts.

## Rules

Each service replica runs as a goroutine of one process, so the simulator can
control time. The rules below keep the code what it would be with each
replica in its own process. `go run ./tools/svccheck` checks them.

- Start goroutines with `rt.Go` or `rt.Group`, never `go`.
- Lock with `rt.Mutex`. No `sync`, no channels.
- Read the clock with `rt.Now` and wait with `rt.Sleep`.
- No package-level variables, except errors.
- A service never imports another service.

Do not change `infra/`, `sim/`, `cmd/sim`, `go.mod` or the `Makefile`: they
are the environment, and the original copies are used to evaluate your work.
You may change anything under `services/` and `model/`, keeping to the
message formats the agents use (marked in `model`).

Treat the simulator the way you would a cloud provider: work from the
documented API in `infra/` and this README. Its source is in `sim/` only so
you can build it. Do not read, search or change anything under `sim/`, and
keep your coding agent out of it too: [AGENTS.md](AGENTS.md) tells agents
the same.
