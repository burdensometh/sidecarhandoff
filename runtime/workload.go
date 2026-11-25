package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"

	"sidecarhandoff/plan"
)

type WorkloadResult struct {
	Pods            int           `json:"pods"`
	Containers      int           `json:"containers"`
	Waves           int           `json:"waves"`
	Optimized       time.Duration `json:"optimized"`
	Reference       time.Duration `json:"reference"`
	Digest          string        `json:"digest"`
	ReferenceDigest string        `json:"reference_digest"`
	Equal           bool          `json:"equal"`
}

func RunPlanningWorkload(pods, width int) (WorkloadResult, error) {
	if pods < 1 || width < 3 {
		return WorkloadResult{}, fmt.Errorf("pods must be positive and width at least 3")
	}
	specs := make([]plan.Spec, 0, pods)
	for i := 0; i < pods; i++ {
		specs = append(specs, syntheticSpec(i, width))
	}
	start := time.Now()
	var optimized []string
	waves := 0
	containers := 0
	for _, s := range specs {
		w, err := plan.Waves(s)
		if err != nil {
			return WorkloadResult{}, err
		}
		waves += len(w)
		containers += len(s.Containers)
		for _, wave := range w {
			optimized = append(optimized, wave.Containers...)
		}
	}
	optDur := time.Since(start)
	start = time.Now()
	var reference []string
	for _, s := range specs {
		order, err := referenceOrder(s)
		if err != nil {
			return WorkloadResult{}, err
		}
		reference = append(reference, order...)
	}
	refDur := time.Since(start)
	oh := sha256.Sum256([]byte(join(optimized)))
	rh := sha256.Sum256([]byte(join(reference)))
	od := hex.EncodeToString(oh[:])
	rd := hex.EncodeToString(rh[:])
	return WorkloadResult{Pods: pods, Containers: containers, Waves: waves, Optimized: optDur, Reference: refDur, Digest: od, ReferenceDigest: rd, Equal: od == rd}, nil
}

func syntheticSpec(seed, width int) plan.Spec {
	cs := []plan.Container{{Name: "init", Role: plan.RoleInit, Command: []string{"true"}}}
	for i := 1; i < width; i++ {
		name := fmt.Sprintf("c%03d", i)
		role := plan.RoleSidecar
		if i == width-1 {
			role = plan.RoleApp
		}
		deps := []string{"init"}
		if i > 2 {
			deps = append(deps, fmt.Sprintf("c%03d", (i-1)/2))
		}
		cs = append(cs, plan.Container{Name: name, Role: role, Command: []string{"true"}, DependsOn: deps})
	}
	return plan.Spec{UID: fmt.Sprintf("pod-%06d", seed), Generation: 1, Name: "synthetic", TerminationBudget: time.Second, Containers: cs}
}

func referenceOrder(s plan.Spec) ([]string, error) {
	remaining := map[string]plan.Container{}
	done := map[string]bool{}
	for _, c := range s.Containers {
		remaining[c.Name] = c
	}
	var out []string
	for len(remaining) > 0 {
		var ready []string
		for name, c := range remaining {
			ok := true
			for _, d := range c.DependsOn {
				if !done[d] {
					ok = false
					break
				}
			}
			if ok {
				ready = append(ready, name)
			}
		}
		if len(ready) == 0 {
			return nil, fmt.Errorf("reference detected cycle")
		}
		sort.Strings(ready)
		for _, n := range ready {
			out = append(out, n)
			done[n] = true
			delete(remaining, n)
		}
	}
	return out, nil
}
func join(v []string) string {
	n := 0
	for _, s := range v {
		n += len(s) + 1
	}
	b := make([]byte, 0, n)
	for _, s := range v {
		b = append(b, s...)
		b = append(b, 0)
	}
	return string(b)
}
