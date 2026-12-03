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
go run ./cmd/sidecarhandoff migrate -v1 examples/v1-events.jsonl -spec examples/pod.json -dir ./var/migrated
```

`run` starts short-lived local commands from the example. The process identity is `(pod UID, pod generation, container name, attempt)`; a PID is only an observed fact for that identity. The event ledger is checksummed JSONL. A torn final line is discarded on reopen, while corruption before the tail is rejected.

## Migrating v1 records

The v1 event format (`records.V1Event`) records only `seq`, `time`, `container`, `action`, `attempt`, `pid`, and `exit_code`; it has no pod UID/generation or container role. `sidecarhandoff migrate` replays those records through a **frozen spec** (`-spec`, the same validated `plan.Spec` a run would freeze as `spec.json`):

- The spec supplies pod UID, pod generation, and each container's role. Every container-scoped event receives the stable `state.Identity (pod UID, generation, container, attempt)` derived deterministically from the v1 fields; new chain sequences are contiguous from 1 and each envelope gets its content-linked checksum identity.
- Original event timestamps and exit codes are preserved (`exit_code` lands in `state.ExitReceipt` with the original observation time; the v1 PID lands in `attempt-started`).
- A successful init (`started` + `exited` with code 0) replays to `terminated` with its exit receipt and stays completed; dependants treat it as done without restart.
- A long-running participant whose last fact is `started`/`ready` without a terminal exit replays to `running`/`ready` with its attempt and PID — a recoverable attempt that `runtime.Coordinator.Recover` fences as `attempt-lost` and replaces with the next attempt.
- Migration is rejected when the frozen spec is missing or invalid, when the spec declares duplicate container names, or when a v1 event names a container absent from the spec (as well as malformed times/actions/attempts or a chain that cannot replay).
- The conversion is pure and deterministic: migrating the same records against the same spec twice yields deeply equal reports and byte-identical `events.jsonl`/`spec.json`; materializing into a directory that already contains a run is refused.

The library entry points are `records.Migrate` (full `MigrationReport`), `records.MigrateV1WithSpec` (chain only), and `records.MigrateFiles`/`records.MigrateInto` (disk run). The v1 input may be JSONL or a single JSON array.

## Package map

- `plan`: specification validation and dependency-wave planning.
- `state`: attempt-scoped state machine and snapshots.
- `probe`: threshold evaluation with generation fencing.
- `runtime`: real process handles and orchestration.
- `terminate`: reverse dependency shutdown and deadline allocation.
- `records`: checksummed events, snapshots, and spec-driven v1 migration.

The project intentionally does not publish service endpoints, schedule Pods across nodes, supervise host services, or cache process outputs.
