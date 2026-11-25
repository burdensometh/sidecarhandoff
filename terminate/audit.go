package terminate

import (
	"fmt"
	"sidecarhandoff/plan"
	"sidecarhandoff/state"
	"sort"
	"time"
)

type AuditIssue struct {
	Code      string `json:"code"`
	Container string `json:"container,omitempty"`
	Detail    string `json:"detail"`
}
type Audit struct {
	DeadlineMet bool         `json:"deadline_met"`
	AllReceipts bool         `json:"all_receipts"`
	OrderValid  bool         `json:"order_valid"`
	Forced      []string     `json:"forced"`
	Issues      []AuditIssue `json:"issues"`
}

func AuditResults(spec plan.Spec, p ShutdownPlan, results []Result) Audit {
	a := Audit{DeadlineMet: true, AllReceipts: true, OrderValid: true}
	byName := map[string]Result{}
	for _, r := range results {
		byName[r.Container] = r
		if r.Forced {
			a.Forced = append(a.Forced, r.Container)
		}
		if r.Error != "" {
			a.AllReceipts = false
			a.Issues = append(a.Issues, AuditIssue{Code: "stop-error", Container: r.Container, Detail: r.Error})
			continue
		}
		if r.Receipt.ObservedAt.After(p.Deadline) {
			a.DeadlineMet = false
			a.Issues = append(a.Issues, AuditIssue{Code: "late-exit", Container: r.Container, Detail: r.Receipt.ObservedAt.Format(time.RFC3339Nano)})
		}
	}
	for _, stop := range p.Stops {
		r, ok := byName[stop.Container]
		if !ok {
			a.AllReceipts = false
			a.Issues = append(a.Issues, AuditIssue{Code: "missing-result", Container: stop.Container, Detail: "planned stop has no result"})
			continue
		}
		if r.Receipt.Identity != stop.Identity && r.Error == "" {
			a.AllReceipts = false
			a.Issues = append(a.Issues, AuditIssue{Code: "identity-mismatch", Container: stop.Container, Detail: r.Receipt.Identity.String()})
		}
	}
	idx := spec.Index()
	wave := map[string]int{}
	for _, s := range p.Stops {
		wave[s.Container] = s.Wave
	}
	for name, c := range idx {
		for _, dep := range c.DependsOn {
			if _, ok := wave[name]; !ok {
				continue
			}
			if _, ok := wave[dep]; !ok {
				continue
			}
			if wave[name] > wave[dep] {
				a.OrderValid = false
				a.Issues = append(a.Issues, AuditIssue{Code: "provider-stops-first", Container: dep, Detail: fmt.Sprintf("dependant %s wave %d provider wave %d", name, wave[name], wave[dep])})
			}
		}
	}
	sort.Strings(a.Forced)
	sort.Slice(a.Issues, func(i, j int) bool {
		if a.Issues[i].Container == a.Issues[j].Container {
			return a.Issues[i].Code < a.Issues[j].Code
		}
		return a.Issues[i].Container < a.Issues[j].Container
	})
	return a
}

func ExpectedLiveAt(p *state.PodState, at time.Time) []state.Identity {
	var out []state.Identity
	if p == nil {
		return out
	}
	for _, name := range p.Names() {
		c := p.Containers[name]
		if c.Attempt == 0 {
			continue
		}
		if c.Phase == state.ContainerRunning || c.Phase == state.ContainerReady || c.Phase == state.ContainerStopping {
			if c.StartedAt.IsZero() || !c.StartedAt.After(at) {
				out = append(out, c.Identity(p))
			}
		}
	}
	return out
}
