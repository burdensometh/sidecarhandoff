# SidecarHandoff

SidecarHandoff is a small Pod-local lifecycle coordinator. It models classic init containers, restartable native sidecars, applications, and ordinary sidecars; starts real local processes in dependency waves; gates dependants on startup evidence; records attempt-scoped process facts; and shuts a Pod down against one absolute deadline.

The repository uses only the Go standard library. Author-only fault variants and hidden probes are kept outside this directory.

## Quick start

```bash
go test ./...
go run ./cmd/sidecarhandoff plan -spec examples/pod.json
go run ./cmd/sidecarhandoff run -spec examples/pod.json -dir ./var/demo
go run ./cmd/sidecarhandoff inspect -dir ./var/demo
go run ./cmd/sidecarhandoff workload -pods 500 -width 12
```

`run` starts short-lived local commands from the example. The process identity is `(pod UID, pod generation, container name, attempt)`; a PID is only an observed fact for that identity. The event ledger is checksummed JSONL. A torn final line is discarded on reopen, while corruption before the tail is rejected.

## Generation handoff

A running pod accepts a higher-generation spec without disturbing healthy work. `plan.Diff` partitions every participant:

- **Keep** — command, role and dependencies are all unchanged. The live process is retained, and so is its explicit identity: its original `pod generation` and attempt keep attributing every existing start, probe and exit fact.
- **Replace** — command, role or dependencies changed (or the container is new/removed). The old attempt is stopped and must exit under its old identity before the revision commits; a fresh attempt then starts under the new generation.
- **Added / removed** containers are inserted into or deleted from state.

Dependency edges follow the current spec, so a deleted edge unblocks its former dependant immediately, while a newly added edge keeps the consumer waiting until that provider is ready. Probes and exits observed after the handoff carry the post-handoff identity.

The decision is durably recorded two ways before anything is stopped: a `handoff.json` plan on disk and, once all retirements complete, a `generation-handoff` event in the ledger. Any failure — during retirement, commit, or replacement scheduling — leaves the plan in place so a retry (or a `-resume` reopen after a crash) converges on the identical keep/replace/add/remove set. The plan is removed only after replacement scheduling has succeeded.

Deposit a new spec for a running coordinator and inspect a recovered run:

```bash
go run ./cmd/sidecarhandoff handoff -spec examples/pod-v2.json -dir ./var/demo
go run ./cmd/sidecarhandoff run -spec examples/pod.json -dir ./var/demo -resume
```


## Package map

- `plan`: specification validation and dependency-wave planning.
- `state`: attempt-scoped state machine and snapshots.
- `probe`: threshold evaluation with generation fencing.
- `runtime`: real process handles and orchestration.
- `terminate`: reverse dependency shutdown and deadline allocation.
- `records`: checksummed events, snapshots, and v1 migration.

The project intentionally does not publish service endpoints, schedule Pods across nodes, supervise host services, or cache process outputs.
