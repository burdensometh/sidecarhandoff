package plan

import (
	"errors"
	"fmt"
	"sort"
)

type ChangeKind string

const (
	ChangeAdded        ChangeKind = "added"
	ChangeRemoved      ChangeKind = "removed"
	ChangeCommand      ChangeKind = "command"
	ChangeDependencies ChangeKind = "dependencies"
	ChangeProbe        ChangeKind = "probe"
	ChangeRole         ChangeKind = "role"
	ChangeRestart      ChangeKind = "restart"
	ChangePreparation  ChangeKind = "preparation"
)

type Change struct {
	Container  string       `json:"container"`
	Kinds      []ChangeKind `json:"kinds"`
	Disruptive bool         `json:"disruptive"`
	Reason     string       `json:"reason"`
}
type Revision struct {
	FromGeneration  int64    `json:"from_generation"`
	ToGeneration    int64    `json:"to_generation"`
	Changes         []Change `json:"changes"`
	KeepAttempts    []string `json:"keep_attempts"`
	ReplaceAttempts []string `json:"replace_attempts"`
}

func Diff(oldSpec, newSpec Spec) (Revision, error) {
	if err := Validate(oldSpec); err != nil {
		return Revision{}, fmt.Errorf("old spec: %w", err)
	}
	if err := Validate(newSpec); err != nil {
		return Revision{}, fmt.Errorf("new spec: %w", err)
	}
	if oldSpec.UID != newSpec.UID {
		return Revision{}, errors.New("pod UID cannot change in a revision")
	}
	if newSpec.Generation <= oldSpec.Generation {
		return Revision{}, errors.New("new generation must increase")
	}
	r := Revision{FromGeneration: oldSpec.Generation, ToGeneration: newSpec.Generation}
	old := oldSpec.Index()
	next := newSpec.Index()
	names := map[string]bool{}
	for n := range old {
		names[n] = true
	}
	for n := range next {
		names[n] = true
	}
	ordered := make([]string, 0, len(names))
	for n := range names {
		ordered = append(ordered, n)
	}
	sort.Strings(ordered)
	for _, name := range ordered {
		a, aok := old[name]
		b, bok := next[name]
		ch := Change{Container: name}
		switch {
		case !aok:
			ch.Kinds = []ChangeKind{ChangeAdded}
			ch.Disruptive = true
			ch.Reason = "new lifecycle participant"
		case !bok:
			ch.Kinds = []ChangeKind{ChangeRemoved}
			ch.Disruptive = true
			ch.Reason = "running participant removed"
		default:
			if a.Role != b.Role {
				ch.Kinds = append(ch.Kinds, ChangeRole)
				ch.Disruptive = true
				ch.Reason = "role changes completion and shutdown semantics"
			}
			if !sameStrings(a.Command, b.Command) || !sameStrings(a.Env, b.Env) {
				ch.Kinds = append(ch.Kinds, ChangeCommand)
				ch.Disruptive = true
				if ch.Reason == "" {
					ch.Reason = "process image changed"
				}
			}
			if !sameSet(a.DependsOn, b.DependsOn) {
				ch.Kinds = append(ch.Kinds, ChangeDependencies)
				ch.Disruptive = true
				if ch.Reason == "" {
					ch.Reason = "startup or shutdown ordering changed"
				}
			}
			if !sameProbe(a.StartupProbe, b.StartupProbe) || !sameProbe(a.ReadinessProbe, b.ReadinessProbe) {
				ch.Kinds = append(ch.Kinds, ChangeProbe)
				if ch.Reason == "" {
					ch.Reason = "probe policy changed"
				}
			}
			if a.Restart != b.Restart {
				ch.Kinds = append(ch.Kinds, ChangeRestart)
				if ch.Reason == "" {
					ch.Reason = "restart policy changed"
				}
			}
			if !samePreparation(a.Preparation, b.Preparation) {
				ch.Kinds = append(ch.Kinds, ChangePreparation)
				ch.Disruptive = true
				if ch.Reason == "" {
					ch.Reason = "preparation gate changed"
				}
			}
		}
		if len(ch.Kinds) > 0 {
			r.Changes = append(r.Changes, ch)
		}
		if bok && aok && !ch.Disruptive {
			r.KeepAttempts = append(r.KeepAttempts, name)
		} else if aok || bok {
			r.ReplaceAttempts = append(r.ReplaceAttempts, name)
		}
	}
	return r, nil
}
func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]string(nil), a...)
	y := append([]string(nil), b...)
	sort.Strings(x)
	sort.Strings(y)
	return sameStrings(x, y)
}
func sameProbe(a, b *ProbePolicy) bool {
	if a == nil || b == nil {
		return a == b
	}
	x := a.Normalize()
	y := b.Normalize()
	return x.Kind == y.Kind && sameStrings(x.Command, y.Command) && x.InitialDelay == y.InitialDelay && x.Period == y.Period && x.Timeout == y.Timeout && x.SuccessThreshold == y.SuccessThreshold && x.FailureThreshold == y.FailureThreshold
}

func samePreparation(a, b *Preparation) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Init != b.Init || a.TTL != b.TTL {
		return false
	}
	if a.Cache == nil || b.Cache == nil {
		return a.Cache == b.Cache
	}
	return a.Cache.Path == b.Cache.Path
}

func (r Revision) Affects(name string) bool {
	for _, c := range r.Changes {
		if c.Container == name {
			return true
		}
	}
	return false
}
func (r Revision) ChangeFor(name string) (Change, bool) {
	for _, c := range r.Changes {
		if c.Container == name {
			return c, true
		}
	}
	return Change{}, false
}
