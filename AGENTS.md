# Instructions for coding agents

Read `README.md` and `TICKET.md` first.

## Do not read sim/

`sim/` is the simulator: the stand-in for the store, the queues, the cloud
and the agents. Its source is here only so it can be built. Do not read,
list, search or change anything under `sim/`, and do not run commands that
print its contents (`cat`, `grep`, `go doc`, a disassembler). Exclude it
from repository-wide searches.

Work from the interfaces in `infra/` and the README, the way you would work
against a cloud provider whose code you cannot see. What the simulator
does today is not a contract: production is free to behave differently
within what `infra/` documents.

## Build and run

From the repository root:

```
make build                    # once: builds the simulator into bin/
go run ./cmd/sim              # runs the services against it; -h lists the flags and faults
go run ./tools/svccheck       # checks the rules in the README
```

Without make: `go build -o bin/simserver ./sim/simserver` (on Windows,
`-o bin\simserver.exe`).

## What you may change

Only `services/` and `model/`. `infra/`, `sim/`, `cmd/sim`, `go.mod` and
the `Makefile` are the environment: grading uses its own copies.
