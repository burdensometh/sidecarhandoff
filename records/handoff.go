package records

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"sidecarhandoff/plan"
)

// HandoffPlan is written durably before any process is retired. A crash
// between retire and commit reopens the same plan, so the handoff partition
// cannot drift across retries.
type HandoffPlan struct {
	WrittenAt time.Time     `json:"written_at"`
	Spec      plan.Spec     `json:"spec"`
	Revision  plan.Revision `json:"revision"`
}

func handoffPath(dir string) string { return filepath.Join(dir, "handoff.json") }

// HandoffRequestPath is where an operator (or another process) deposits a
// higher-generation spec for a running coordinator to apply.
func HandoffRequestPath(dir string) string { return filepath.Join(dir, "handoff-request.json") }

// DepositHandoffRequest atomically publishes a new spec for a run to adopt.
func DepositHandoffRequest(dir string, spec plan.Spec) error {
	if err := plan.Validate(spec); err != nil {
		return err
	}
	data, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return err
	}
	tmp := HandoffRequestPath(dir) + ".tmp." + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err = os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, HandoffRequestPath(dir))
}

// TakeHandoffRequest removes and decodes a deposited request, returning
// os.ErrNotExist when none is present.
func TakeHandoffRequest(dir string) (*plan.Spec, error) {
	data, err := os.ReadFile(HandoffRequestPath(dir))
	if err != nil {
		return nil, err
	}
	var spec plan.Spec
	if err = json.Unmarshal(data, &spec); err != nil {
		return nil, err
	}
	return &spec, nil
}

// SaveHandoffPlan persists the revision decision. A plan already on disk for
// the same target generation is accepted and overwritten so a retried call
// converges; a different pending target is rejected.
func (r *Run) SaveHandoffPlan(planFile HandoffPlan) error {
	if r.Dir == "" {
		return errors.New("run has no directory")
	}
	if existing, err := r.ReadHandoffPlan(); err == nil {
		if existing.Spec.Generation != planFile.Spec.Generation {
			return fmt.Errorf("handoff to generation %d already pending", existing.Spec.Generation)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	data, err := json.MarshalIndent(planFile, "", "  ")
	if err != nil {
		return err
	}
	tmp := handoffPath(r.Dir) + ".tmp." + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err = os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err = os.Rename(tmp, handoffPath(r.Dir)); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func (r *Run) ReadHandoffPlan() (*HandoffPlan, error) {
	data, err := os.ReadFile(handoffPath(r.Dir))
	if err != nil {
		return nil, err
	}
	var p HandoffPlan
	if err = json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

func (r *Run) ClearHandoffPlan() error {
	err := os.Remove(handoffPath(r.Dir))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// AdoptSpec swaps the run's declared spec for the handoff target and rewrites
// spec.json atomically. The event ledger remains the source of truth for
// state; the digest is cross-checked against it on every reopen.
func (r *Run) AdoptSpec(spec plan.Spec) error {
	if err := plan.Validate(spec); err != nil {
		return err
	}
	if spec.UID != r.Spec.UID {
		return errors.New("pod UID cannot change in a revision")
	}
	specPath := filepath.Join(r.Dir, "spec.json")
	tmp := specPath + ".tmp." + strconv.FormatInt(time.Now().UnixNano(), 10)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err = plan.Encode(f, spec); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, specPath); err != nil {
		os.Remove(tmp)
		return err
	}
	r.Spec = spec
	return nil
}
