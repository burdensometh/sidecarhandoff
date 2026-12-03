package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Role captures lifecycle semantics, not merely display metadata.
type Role string

const (
	RoleInit          Role = "init"
	RoleNativeSidecar Role = "native-sidecar"
	RoleApp           Role = "app"
	RoleSidecar       Role = "sidecar"
)

func (r Role) Valid() bool {
	switch r {
	case RoleInit, RoleNativeSidecar, RoleApp, RoleSidecar:
		return true
	default:
		return false
	}
}

func (r Role) LongRunning() bool { return r != RoleInit }

type RestartPolicy string

const (
	RestartNever     RestartPolicy = "never"
	RestartOnFailure RestartPolicy = "on-failure"
	RestartAlways    RestartPolicy = "always"
)

type ProbePolicy struct {
	Kind             string        `json:"kind"`
	Command          []string      `json:"command,omitempty"`
	InitialDelay     time.Duration `json:"initial_delay,omitempty"`
	Period           time.Duration `json:"period,omitempty"`
	Timeout          time.Duration `json:"timeout,omitempty"`
	SuccessThreshold int           `json:"success_threshold,omitempty"`
	FailureThreshold int           `json:"failure_threshold,omitempty"`
}

func (p ProbePolicy) Normalize() ProbePolicy {
	if p.Period <= 0 {
		p.Period = time.Second
	}
	if p.Timeout <= 0 {
		p.Timeout = p.Period
	}
	if p.SuccessThreshold <= 0 {
		p.SuccessThreshold = 1
	}
	if p.FailureThreshold <= 0 {
		p.FailureThreshold = 3
	}
	return p
}

// CacheScheme qualifies a preparation from a local cache record. The record
// must name the current run (pod UID and generation) and be unexpired.
type CacheScheme struct {
	Path string `json:"path"`
}

// Preparation gates a consumer on a preparation step that two alternative
// schemes can complete: a local cache record or a classic init container.
// The consumer may start once either scheme holds a valid qualification for
// the current run; TTL bounds how long an init-granted qualification stays
// valid (zero means the rest of the run).
type Preparation struct {
	Cache *CacheScheme  `json:"cache"`
	Init  string        `json:"init"`
	TTL   time.Duration `json:"ttl,omitempty"`
}

func (p Preparation) Clone() Preparation {
	o := p
	if p.Cache != nil {
		c := *p.Cache
		o.Cache = &c
	}
	return o
}

type Container struct {
	Name           string        `json:"name"`
	Role           Role          `json:"role"`
	Command        []string      `json:"command"`
	Env            []string      `json:"env,omitempty"`
	DependsOn      []string      `json:"depends_on,omitempty"`
	Restart        RestartPolicy `json:"restart,omitempty"`
	StartupProbe   *ProbePolicy  `json:"startup_probe,omitempty"`
	ReadinessProbe *ProbePolicy  `json:"readiness_probe,omitempty"`
	StopSignal     string        `json:"stop_signal,omitempty"`
	StopWeight     int           `json:"stop_weight,omitempty"`
	Preparation    *Preparation  `json:"preparation,omitempty"`
}

func (c Container) Clone() Container {
	o := c
	o.Command = append([]string(nil), c.Command...)
	o.Env = append([]string(nil), c.Env...)
	o.DependsOn = append([]string(nil), c.DependsOn...)
	if c.StartupProbe != nil {
		p := *c.StartupProbe
		p.Command = append([]string(nil), p.Command...)
		o.StartupProbe = &p
	}
	if c.ReadinessProbe != nil {
		p := *c.ReadinessProbe
		p.Command = append([]string(nil), p.Command...)
		o.ReadinessProbe = &p
	}
	if c.Preparation != nil {
		p := c.Preparation.Clone()
		o.Preparation = &p
	}
	return o
}

type Spec struct {
	UID               string        `json:"uid"`
	Generation        int64         `json:"generation"`
	Name              string        `json:"name"`
	TerminationBudget time.Duration `json:"termination_budget"`
	Containers        []Container   `json:"containers"`
}

func (s Spec) Clone() Spec {
	o := s
	o.Containers = make([]Container, len(s.Containers))
	for i := range s.Containers {
		o.Containers[i] = s.Containers[i].Clone()
	}
	return o
}

func (s Spec) Index() map[string]Container {
	m := make(map[string]Container, len(s.Containers))
	for _, c := range s.Containers {
		m[c.Name] = c
	}
	return m
}

func (s Spec) Digest() (string, error) {
	canonical := s.Clone()
	for i := range canonical.Containers {
		sort.Strings(canonical.Containers[i].DependsOn)
	}
	sort.Slice(canonical.Containers, func(i, j int) bool { return canonical.Containers[i].Name < canonical.Containers[j].Name })
	b, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

type ValidationError struct {
	Problems []string
}

func (e *ValidationError) Error() string { return strings.Join(e.Problems, "; ") }

func Validate(s Spec) error {
	var problems []string
	if strings.TrimSpace(s.UID) == "" {
		problems = append(problems, "uid is required")
	}
	if s.Generation < 1 {
		problems = append(problems, "generation must be positive")
	}
	if len(s.Containers) == 0 {
		problems = append(problems, "at least one container is required")
	}
	if s.TerminationBudget <= 0 {
		problems = append(problems, "termination_budget must be positive")
	}
	seen := map[string]bool{}
	appCount := 0
	for _, c := range s.Containers {
		if c.Name == "" {
			problems = append(problems, "container name is required")
		}
		if seen[c.Name] {
			problems = append(problems, "duplicate container "+c.Name)
		}
		seen[c.Name] = true
		if !c.Role.Valid() {
			problems = append(problems, fmt.Sprintf("container %s has invalid role %q", c.Name, c.Role))
		}
		if c.Role == RoleApp {
			appCount++
		}
		if len(c.Command) == 0 {
			problems = append(problems, "container "+c.Name+" has empty command")
		}
		if c.Role == RoleInit && c.Restart != "" && c.Restart != RestartNever {
			problems = append(problems, "classic init "+c.Name+" cannot restart")
		}
		if c.StopWeight < 0 {
			problems = append(problems, "container "+c.Name+" has negative stop_weight")
		}
	}
	if appCount == 0 {
		problems = append(problems, "at least one app container is required")
	}
	idx := s.Index()
	for _, c := range s.Containers {
		deps := map[string]bool{}
		for _, d := range c.DependsOn {
			if d == c.Name {
				problems = append(problems, c.Name+" depends on itself")
			}
			if !seen[d] {
				problems = append(problems, fmt.Sprintf("container %s depends on missing %s", c.Name, d))
			}
			if deps[d] {
				problems = append(problems, fmt.Sprintf("container %s repeats dependency %s", c.Name, d))
			}
			deps[d] = true
		}
		if p := c.Preparation; p != nil {
			if c.Role == RoleInit {
				problems = append(problems, "classic init "+c.Name+" cannot declare a preparation")
			}
			if p.Cache == nil || strings.TrimSpace(p.Cache.Path) == "" {
				problems = append(problems, "container "+c.Name+" preparation requires a cache path")
			}
			if p.Init == "" {
				problems = append(problems, "container "+c.Name+" preparation requires an init container")
			} else {
				target, ok := idx[p.Init]
				if !ok {
					problems = append(problems, fmt.Sprintf("container %s preparation names missing init %s", c.Name, p.Init))
				} else if target.Role != RoleInit {
					problems = append(problems, fmt.Sprintf("container %s preparation target %s is not a classic init", c.Name, p.Init))
				}
				if deps[p.Init] {
					problems = append(problems, fmt.Sprintf("container %s both depends on and prepares via %s", c.Name, p.Init))
				}
			}
			if p.TTL < 0 {
				problems = append(problems, "container "+c.Name+" preparation has negative ttl")
			}
		}
	}
	if _, err := Waves(s); err != nil {
		problems = append(problems, err.Error())
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return &ValidationError{Problems: problems}
	}
	return nil
}

type Wave struct {
	Number     int      `json:"number"`
	Containers []string `json:"containers"`
}

func Waves(s Spec) ([]Wave, error) {
	idx := s.Index()
	indegree := make(map[string]int, len(idx))
	followers := make(map[string][]string, len(idx))
	for _, c := range s.Containers {
		indegree[c.Name] = len(c.DependsOn)
		for _, d := range c.DependsOn {
			followers[d] = append(followers[d], c.Name)
		}
	}
	var ready []string
	for name, n := range indegree {
		if n == 0 {
			ready = append(ready, name)
		}
	}
	var out []Wave
	visited := 0
	for len(ready) > 0 {
		sort.Strings(ready)
		wave := append([]string(nil), ready...)
		out = append(out, Wave{Number: len(out), Containers: wave})
		ready = nil
		for _, name := range wave {
			visited++
			for _, next := range followers[name] {
				indegree[next]--
				if indegree[next] == 0 {
					ready = append(ready, next)
				}
			}
		}
	}
	if visited != len(idx) {
		var cycle []string
		for name, n := range indegree {
			if n > 0 {
				cycle = append(cycle, name)
			}
		}
		sort.Strings(cycle)
		return nil, fmt.Errorf("dependency cycle involves %s", strings.Join(cycle, ","))
	}
	return out, nil
}

func ReverseWaves(s Spec) ([]Wave, error) {
	w, err := Waves(s)
	if err != nil {
		return nil, err
	}
	for i, j := 0, len(w)-1; i < j; i, j = i+1, j-1 {
		w[i], w[j] = w[j], w[i]
	}
	for i := range w {
		w[i].Number = i
	}
	return w, nil
}

func Dependants(s Spec, name string) ([]string, error) {
	if _, ok := s.Index()[name]; !ok {
		return nil, errors.New("unknown container: " + name)
	}
	seen := map[string]bool{}
	changed := true
	for changed {
		changed = false
		for _, c := range s.Containers {
			for _, d := range c.DependsOn {
				if d == name || seen[d] {
					if !seen[c.Name] {
						seen[c.Name] = true
						changed = true
					}
				}
			}
		}
	}
	delete(seen, name)
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}
