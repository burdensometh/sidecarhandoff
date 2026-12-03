package records

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

type Run struct {
	Dir          string
	Spec         plan.Spec
	State        *state.PodState
	Ledger       *Ledger
	Events       []state.Event
	RepairedTail bool
	Discarded    int64
}

func CreateRun(dir string, spec plan.Spec, now time.Time) (*Run, error) {
	if err := plan.Validate(spec); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	specPath := filepath.Join(dir, "spec.json")
	if _, err := os.Stat(specPath); err == nil {
		return nil, fmt.Errorf("run already exists at %s", dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	f, err := os.OpenFile(specPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	if err = plan.Encode(f, spec); err != nil {
		f.Close()
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	p, err := state.NewPod(spec, now)
	if err != nil {
		return nil, err
	}
	opened, err := Open(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		return nil, err
	}
	run := &Run{Dir: dir, Spec: spec, State: p, Ledger: opened.Ledger}
	machine := state.Machine{Pod: p, Sink: run.Ledger.Append, Now: func() time.Time { return now }}
	e, _ := state.NewEvent(now, state.EventPodCreated, map[string]any{"spec_digest": p.SpecDigest})
	if err = machine.Commit(e); err != nil {
		run.Close()
		return nil, err
	}
	run.State = machine.Pod
	if err = WriteSnapshot(filepath.Join(dir, "snapshot.json"), run.State); err != nil {
		run.Close()
		return nil, err
	}
	return run, nil
}

func OpenRun(dir string) (*Run, error) {
	f, err := os.Open(filepath.Join(dir, "spec.json"))
	if err != nil {
		return nil, err
	}
	spec, err := plan.Decode(f)
	f.Close()
	if err != nil {
		return nil, err
	}
	opened, err := Open(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		return nil, err
	}
	base, err := state.NewPod(spec, time.Unix(0, 0).UTC())
	if err != nil {
		opened.Ledger.Close()
		return nil, err
	}
	if len(opened.Events) > 0 {
		base.CreatedAt = opened.Events[0].At
		base.UpdatedAt = base.CreatedAt
	}
	p, err := Replay(base, opened.Events)
	if err != nil {
		opened.Ledger.Close()
		return nil, err
	}
	digest, err := spec.Digest()
	if err != nil {
		opened.Ledger.Close()
		return nil, err
	}
	if p.SpecDigest != digest {
		opened.Ledger.Close()
		return nil, fmt.Errorf("spec digest changed: state %s current %s", p.SpecDigest, digest)
	}
	return &Run{Dir: dir, Spec: spec, State: p, Ledger: opened.Ledger, Events: opened.Events, RepairedTail: opened.RepairedTail, Discarded: opened.BytesDiscarded}, nil
}

func (r *Run) SaveSnapshot() error {
	return WriteSnapshot(filepath.Join(r.Dir, "snapshot.json"), r.State)
}
func (r *Run) Close() error {
	if r.Ledger == nil {
		return nil
	}
	return r.Ledger.Close()
}
func (r *Run) StatusJSON() ([]byte, error) {
	return json.MarshalIndent(struct {
		Spec         plan.Spec       `json:"spec"`
		State        *state.PodState `json:"state"`
		RepairedTail bool            `json:"repaired_tail"`
		Discarded    int64           `json:"discarded_bytes"`
	}{r.Spec, r.State, r.RepairedTail, r.Discarded}, "", "  ")
}
