package records

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

// ChainLink is the stable, content-derived identity of one event in the
// migrated checksum chain. The link sequence matches state.Event.Sequence and
// Checksum is the envelope checksum computed with the same construction as
// Ledger.Append, so a migrated chain can be verified line by line.
type ChainLink struct {
	Sequence uint64 `json:"sequence"`
	Previous string `json:"previous,omitempty"`
	Checksum string `json:"checksum"`
}

// ContainerMigration is the deterministic outcome for one container declared
// by the frozen spec.
type ContainerMigration struct {
	Name        string               `json:"name"`
	Role        plan.Role            `json:"role"`
	Attempts    []int64              `json:"attempts"`
	EventCount  int                  `json:"event_count"`
	Phase       state.ContainerPhase `json:"phase"`
	PID         int                  `json:"pid,omitempty"`
	ExitCode    *int                 `json:"exit_code,omitempty"`
	Completed   bool                 `json:"completed"`
	Recoverable bool                 `json:"recoverable"`
}

// MigrationReport is the deterministic result of migrating v1 records against
// a frozen plan.Spec. The same input records and spec always yield a report
// with byte-identical Events and Chain links.
type MigrationReport struct {
	PodUID     string               `json:"pod_uid"`
	Generation int64                `json:"generation"`
	SpecDigest string               `json:"spec_digest"`
	InputCount int                  `json:"input_count"`
	Events     []state.Event        `json:"events"`
	Chain      []ChainLink          `json:"chain"`
	ChainHead  string               `json:"chain_head"`
	Containers []ContainerMigration `json:"containers"`
}

// Migrate converts v1 records into the version-2 event chain using the frozen
// spec for pod UID, pod generation and container roles. Every container-scoped
// event receives the complete stable state.Identity derived from the spec and
// the v1 (container, attempt). Original timestamps and exit codes are preserved.
//
// The conversion is pure and deterministic: calling it twice with the same
// records and spec returns deeply equal reports.
func Migrate(events []V1Event, spec plan.Spec) (*MigrationReport, error) {
	return buildMigration(events, spec)
}

// MigrateV1WithSpec is the event-chain-only form of Migrate.
func MigrateV1WithSpec(events []V1Event, spec plan.Spec) ([]state.Event, error) {
	report, err := buildMigration(events, spec)
	if err != nil {
		return nil, err
	}
	return report.Events, nil
}

// MigrateWithSpec is an alias for MigrateV1WithSpec.
func MigrateWithSpec(events []V1Event, spec plan.Spec) ([]state.Event, error) {
	return MigrateV1WithSpec(events, spec)
}

// MigrateV1Spec is another alias for MigrateV1WithSpec.
func MigrateV1Spec(events []V1Event, spec plan.Spec) ([]state.Event, error) {
	return MigrateV1WithSpec(events, spec)
}

func validateFrozenSpec(spec plan.Spec) (map[string]plan.Container, string, error) {
	if err := plan.Validate(spec); err != nil {
		return nil, "", fmt.Errorf("frozen spec rejected: %w", err)
	}
	idx := make(map[string]plan.Container, len(spec.Containers))
	for _, c := range spec.Containers {
		if _, dup := idx[c.Name]; dup {
			return nil, "", fmt.Errorf("frozen spec has duplicate container name %q", c.Name)
		}
		idx[c.Name] = c
	}
	digest, err := spec.Digest()
	if err != nil {
		return nil, "", err
	}
	return idx, digest, nil
}

type containerAccumulator struct {
	attempts    []int64
	seenAttempt map[int64]bool
	eventCount  int
}

func buildMigration(events []V1Event, spec plan.Spec) (*MigrationReport, error) {
	idx, digest, err := validateFrozenSpec(spec)
	if err != nil {
		return nil, err
	}
	out := make([]state.Event, 0, len(events))
	acc := map[string]*containerAccumulator{}
	ensure := func(name string) *containerAccumulator {
		a := acc[name]
		if a == nil {
			a = &containerAccumulator{seenAttempt: map[int64]bool{}}
			acc[name] = a
		}
		return a
	}
	for i, old := range events {
		line := i + 1
		at, perr := time.Parse(time.RFC3339Nano, old.Time)
		if perr != nil {
			return nil, fmt.Errorf("v1 event line %d (seq %d): parse time %q: %w", line, old.Seq, old.Time, perr)
		}
		e := state.Event{Sequence: uint64(len(out) + 1), At: at, Container: old.Container}
		switch old.Action {
		case "created":
			// The v1 "created" record is the single pod-creation fact; it is
			// not container-scoped and carries no identity, matching the
			// version-2 pod-created convention.
			e.Type = state.EventPodCreated
		case "started", "ready", "exited":
			name := strings.TrimSpace(old.Container)
			if name == "" {
				return nil, fmt.Errorf("v1 event line %d (seq %d) action %q requires a container name", line, old.Seq, old.Action)
			}
			if _, ok := idx[name]; !ok {
				return nil, fmt.Errorf("v1 event line %d (seq %d) names container %q absent from frozen spec", line, old.Seq, name)
			}
			if old.Attempt <= 0 {
				return nil, fmt.Errorf("v1 event line %d (seq %d) container %q requires a positive attempt", line, old.Seq, name)
			}
			id := state.Identity{
				PodUID:        spec.UID,
				PodGeneration: spec.Generation,
				Container:     name,
				Attempt:       old.Attempt,
			}
			e.Identity = &id
			a := ensure(name)
			a.eventCount++
			if !a.seenAttempt[old.Attempt] {
				a.seenAttempt[old.Attempt] = true
				a.attempts = append(a.attempts, old.Attempt)
			}
			switch old.Action {
			case "started":
				e.Type = state.EventAttemptStarted
				e.Payload = mustJSON(state.StartPayload{PID: old.PID})
			case "ready":
				e.Type = state.EventContainerReady
			case "exited":
				e.Type = state.EventExitObserved
				// ObservedAt keeps the original record time; the exit code is
				// carried verbatim (including a successful zero).
				receipt := state.ExitReceipt{Identity: id, ExitCode: old.ExitCode, ObservedAt: at}
				e.Payload = mustJSON(receipt)
			}
		default:
			return nil, fmt.Errorf("unsupported v1 action %q at line %d (seq %d)", old.Action, line, old.Seq)
		}
		out = append(out, e)
	}

	// Dry-run replay against a pod built from the frozen spec. This guarantees
	// the generated chain is a valid version-2 chain before it is ever written:
	// sequence contiguity, identity fencing and state transitions all apply.
	base, err := state.NewPod(spec, time.Unix(0, 0).UTC())
	if err != nil {
		return nil, err
	}
	if len(out) > 0 {
		// Mirror OpenRun: the first chain event anchors pod creation time.
		base.CreatedAt = out[0].At
		base.UpdatedAt = base.CreatedAt
	}
	p, err := Replay(base, out)
	if err != nil {
		return nil, fmt.Errorf("migrated v1 chain fails replay: %w", err)
	}

	// Compute the stable envelope identities exactly as the ledger writer will.
	links := make([]ChainLink, 0, len(out))
	previous := ""
	for _, e := range out {
		sum, cerr := checksum(CurrentVersion, previous, e, nil)
		if cerr != nil {
			return nil, cerr
		}
		links = append(links, ChainLink{Sequence: e.Sequence, Previous: previous, Checksum: sum})
		previous = sum
	}

	report := &MigrationReport{
		PodUID:     spec.UID,
		Generation: spec.Generation,
		SpecDigest: digest,
		InputCount: len(events),
		Events:     out,
		Chain:      links,
		ChainHead:  previous,
	}
	names := make([]string, 0, len(spec.Containers))
	for _, c := range spec.Containers {
		names = append(names, c.Name)
	}
	sort.Strings(names)
	for _, name := range names {
		cm := ContainerMigration{Name: name, Role: idx[name].Role, Attempts: []int64{}}
		if a := acc[name]; a != nil {
			cm.Attempts = append(cm.Attempts, a.attempts...)
			cm.EventCount = a.eventCount
			sort.Slice(cm.Attempts, func(i, j int) bool { return cm.Attempts[i] < cm.Attempts[j] })
		}
		if cs := p.Containers[name]; cs != nil {
			cm.Phase = cs.Phase
			cm.PID = cs.PID
			if cs.LastExit != nil {
				code := cs.LastExit.ExitCode
				cm.ExitCode = &code
			}
			// A successful init (or any container) that observed exit 0 is
			// completed and its dependants may proceed without restart.
			cm.Completed = cs.Phase == state.ContainerTerminated &&
				cs.LastExit != nil && cs.LastExit.ExitCode == 0
			// A live attempt with an observed PID is exactly the shape
			// Coordinator.Recover fences (attempt-lost) and restarts from the
			// next attempt; the migrated attempt itself stays recoverable.
			cm.Recoverable = cs.Attempt > 0 && cs.PID != 0 &&
				(cs.Phase == state.ContainerRunning ||
					cs.Phase == state.ContainerReady ||
					cs.Phase == state.ContainerStopping)
		}
		report.Containers = append(report.Containers, cm)
	}
	return report, nil
}

// ReadSpecFile loads and validates a frozen pod spec from disk.
func ReadSpecFile(path string) (plan.Spec, error) {
	f, err := os.Open(path)
	if err != nil {
		return plan.Spec{}, err
	}
	defer f.Close()
	return plan.Decode(f)
}

// ReadV1File reads v1 records from a JSONL file or a single JSON array.
func ReadV1File(path string) ([]V1Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ReadV1All(f)
}

// ReadV1All reads v1 records from JSONL (one record per line, blank lines
// skipped) or from a JSON array document.
func ReadV1All(r io.Reader) ([]V1Event, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var events []V1Event
		if err := json.Unmarshal(trimmed, &events); err != nil {
			return nil, fmt.Errorf("v1 JSON array: %w", err)
		}
		for i, e := range events {
			if e.Seq == 0 || e.Action == "" {
				return nil, fmt.Errorf("v1 array item %d missing seq or action", i+1)
			}
		}
		return events, nil
	}
	return ReadV1(bytes.NewReader(data))
}

// MigrateInto materializes a migrated run directory: the frozen spec is copied
// as spec.json, the new deterministic v2 chain is appended to a checksummed
// events.jsonl, and snapshot.json is written from the replayed state. The
// directory must not already contain a run (spec.json is created exclusively,
// matching CreateRun). The returned Run owns the open ledger; call Close.
func MigrateInto(dir string, spec plan.Spec, events []V1Event) (*Run, *MigrationReport, error) {
	report, err := buildMigration(events, spec)
	if err != nil {
		return nil, nil, err
	}
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return nil, report, err
	}
	specPath := filepath.Join(dir, "spec.json")
	specFile, err := os.OpenFile(specPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		if os.IsExist(err) {
			return nil, report, fmt.Errorf("run already exists at %s", dir)
		}
		return nil, report, err
	}
	if err = plan.Encode(specFile, spec); err != nil {
		_ = specFile.Close()
		return nil, report, err
	}
	if err = specFile.Close(); err != nil {
		return nil, report, err
	}

	opened, err := Open(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		return nil, report, err
	}
	for _, e := range report.Events {
		if err = opened.Ledger.Append(e); err != nil {
			_ = opened.Ledger.Close()
			return nil, report, err
		}
	}

	// Replay the chain that was written. opened.Events was captured when the
	// ledger was opened (before these appends), so replay report.Events here;
	// the on-disk bytes are independently verified by OpenRun afterwards.
	base, err := state.NewPod(spec, time.Unix(0, 0).UTC())
	if err != nil {
		_ = opened.Ledger.Close()
		return nil, report, err
	}
	if len(report.Events) > 0 {
		base.CreatedAt = report.Events[0].At
		base.UpdatedAt = base.CreatedAt
	}
	p, err := Replay(base, report.Events)
	if err != nil {
		_ = opened.Ledger.Close()
		return nil, report, fmt.Errorf("replay written migrated ledger: %w", err)
	}
	if err = WriteSnapshot(filepath.Join(dir, "snapshot.json"), p); err != nil {
		_ = opened.Ledger.Close()
		return nil, report, err
	}
	run := &Run{
		Dir:          dir,
		Spec:         spec,
		State:        p,
		Ledger:       opened.Ledger,
		RepairedTail: opened.RepairedTail,
		Discarded:    opened.BytesDiscarded,
	}
	return run, report, nil
}

// MigrateFiles loads the v1 records from v1Path and the frozen spec from
// specPath, then materializes the migrated run at dir.
func MigrateFiles(v1Path, specPath, dir string) (*Run, *MigrationReport, error) {
	events, err := ReadV1File(v1Path)
	if err != nil {
		return nil, nil, err
	}
	spec, err := ReadSpecFile(specPath)
	if err != nil {
		return nil, nil, err
	}
	return MigrateInto(dir, spec, events)
}
