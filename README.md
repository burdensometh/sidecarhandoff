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

## Package map

- `plan`: specification validation and dependency-wave planning.
- `state`: attempt-scoped state machine and snapshots.
- `probe`: threshold evaluation with generation fencing.
- `runtime`: real process handles and orchestration.
- `terminate`: reverse dependency shutdown and deadline allocation.
- `records`: checksummed events, snapshots, and v1 migration.

The project intentionally does not publish service endpoints, schedule Pods across nodes, supervise host services, or cache process outputs.
