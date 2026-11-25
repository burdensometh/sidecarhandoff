package records

import (
	"bytes"
	"os"
	"path/filepath"
	"sidecarhandoff/plan"
	"sidecarhandoff/state"
	"testing"
	"time"
)

func runSpec() plan.Spec {
	return plan.Spec{UID: "p", Generation: 1, Name: "n", TerminationBudget: time.Second, Containers: []plan.Container{{Name: "app", Role: plan.RoleApp, Command: []string{"true"}}}}
}
func TestLedgerRepairsOnlyTornTail(t *testing.T) {
	dir := t.TempDir()
	r, err := CreateRun(dir, runSpec(), time.Unix(1, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "events.jsonl")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"version":2,"event":`)
	_ = f.Close()
	opened, err := OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	if !opened.RepairedTail || opened.Discarded == 0 {
		t.Fatalf("repair=%v discarded=%d", opened.RepairedTail, opened.Discarded)
	}
}
func TestLedgerRejectsMiddleCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "e.jsonl")
	e := state.Event{Sequence: 1, At: time.Unix(1, 0).UTC(), Type: state.EventPodCreated}
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Ledger.Append(e); err != nil {
		t.Fatal(err)
	}
	e.Sequence = 2
	e.At = time.Unix(2, 0).UTC()
	if err = l.Ledger.Append(e); err != nil {
		t.Fatal(err)
	}
	_ = l.Ledger.Close()
	data, _ := os.ReadFile(path)
	data[10] ^= 1
	_ = os.WriteFile(path, data, 0o644)
	if _, err = Open(path); err == nil {
		t.Fatal("corruption accepted")
	}
}

func TestLedgerRejectsCompleteFinalChecksumCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "e.jsonl")
	e := state.Event{Sequence: 1, At: time.Unix(1, 0).UTC(), Type: state.EventPodCreated}
	opened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = opened.Ledger.Append(e); err != nil {
		t.Fatal(err)
	}
	_ = opened.Ledger.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	needle := []byte(`"checksum":"`)
	index := bytes.Index(data, needle)
	if index < 0 {
		t.Fatal("checksum field missing")
	}
	data[index+len(needle)] = '0'
	if err = os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if repaired, err := Open(path); err == nil {
		repaired.Ledger.Close()
		t.Fatal("complete final checksum corruption was treated as a torn tail")
	}
}
func TestSnapshotDetectsMutation(t *testing.T) {
	p, _ := state.NewPod(runSpec(), time.Unix(1, 0).UTC())
	path := filepath.Join(t.TempDir(), "s.json")
	if err := WriteSnapshot(path, p); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	for i := range data {
		if data[i] == 'p' {
			data[i] = 'q'
			break
		}
	}
	_ = os.WriteFile(path, data, 0o644)
	if _, err := ReadSnapshot(path); err == nil {
		t.Fatal("mutated snapshot accepted")
	}
}
func TestV1MigrationProducesAttemptIdentity(t *testing.T) {
	old := []V1Event{{Seq: 1, Time: "2026-01-01T00:00:00Z", Action: "created"}, {Seq: 2, Time: "2026-01-01T00:00:01Z", Action: "started", Container: "app", Attempt: 1, PID: 7}, {Seq: 3, Time: "2026-01-01T00:00:02Z", Action: "exited", Container: "app", Attempt: 1, ExitCode: 0}}
	events, err := MigrateV1(old, "p", 2)
	if err != nil {
		t.Fatal(err)
	}
	if events[1].Identity.PodGeneration != 2 || events[2].Type != state.EventExitObserved {
		t.Fatal(events)
	}
}
