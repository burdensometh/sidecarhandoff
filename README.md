# SidecarHandoff

SidecarHandoff is a small Pod-local lifecycle coordinator. It models classic init containers, restartable native sidecars, applications, and ordinary sidecars; starts real local processes in dependency waves; gates dependants on startup evidence; records attempt-scoped process facts; and shuts a Pod down against one absolute deadline.

The repository uses only the Go standard library. Author-only fault variants and hidden probes are kept outside this directory.

## Quick start

```bash
go test ./...
go run ./cmd/sidecarhandoff plan -spec examples/pod.json
go run ./cmd/sidecarhandoff run -spec examples/pod.json -dir ./var/demo
go run ./cmd/sidecarhandoff inspect -dir ./var/demo
go run ./cmd/sidecarhandoff resume -dir ./var/demo
go run ./cmd/sidecarhandoff workload -pods 500 -width 12
```

`run` starts short-lived local commands from the example. The process identity is `(pod UID, pod generation, container name, attempt)`; a PID is only an observed fact for that identity. The event ledger is checksummed JSONL. A torn final line is discarded on reopen, while corruption before the tail is rejected.

## Shutdown handoff

When every `app` container has exited, the coordinator automatically enters termination and writes the pod's single absolute `termination_deadline` once; the deadline event is immutable and is replayed on reopen, so a reopened run resumes against the remaining budget instead of gaining a fresh one (`resume` / `Coordinator.Resume` / `Coordinator.Recover` on a terminating run).

`terminate.Build` orders stops with two combined rules:

1. **Reverse dependency safety** — if A depends on B and both are stopped, A's wave is strictly earlier than B's; each wave is a barrier (the runner waits for every stop in the wave before signalling the next). A container still required by a live dependant is therefore never signalled early.
2. **Role handoff** — among releaseable containers, alive apps lead, then unused ordinary sidecars (`role: "sidecar"`), then native sidecars (`role: "native-sidecar"`) in reverse dependency order.

Every `Stop` shares the plan deadline as its `HardDeadline`. The runner sends the effective signal (per-container `stop_signal`, else `TERM`), records the requested signal on the result and the `stop-requested` ledger event, and waits for the process's real `ExitReceipt` (exit code, death signal, observed time). Only when the per-stop soft deadline passes does it send `SIGKILL` (`Forced=true`); the shared hard deadline bounds the post-kill receipt wait. The runtime process handle fans the single real receipt out to both the coordinator watcher and the runner, so neither consumer can steal it or append a duplicate exit event.

## Package map

- `plan`: specification validation and dependency-wave planning.
- `state`: attempt-scoped state machine and snapshots.
- `probe`: threshold evaluation with generation fencing.
- `runtime`: real process handles and orchestration.
- `terminate`: reverse dependency shutdown and deadline allocation.
- `records`: checksummed events, snapshots, and v1 migration.

The project intentionally does not publish service endpoints, schedule Pods across nodes, supervise host services, or cache process outputs.
