package plan

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

type specWire struct {
	UID               string          `json:"uid"`
	Generation        int64           `json:"generation"`
	Name              string          `json:"name"`
	TerminationBudget json.RawMessage `json:"termination_budget"`
	Containers        []containerWire `json:"containers"`
}

type containerWire struct {
	Name           string           `json:"name"`
	Role           Role             `json:"role"`
	Command        []string         `json:"command"`
	Env            []string         `json:"env,omitempty"`
	DependsOn      []string         `json:"depends_on,omitempty"`
	Restart        RestartPolicy    `json:"restart,omitempty"`
	StartupProbe   *probeWire       `json:"startup_probe,omitempty"`
	ReadinessProbe *probeWire       `json:"readiness_probe,omitempty"`
	StopSignal     string           `json:"stop_signal,omitempty"`
	StopWeight     int              `json:"stop_weight,omitempty"`
	Preparation    *preparationWire `json:"preparation,omitempty"`
}

type preparationWire struct {
	Cache *cacheWire      `json:"cache,omitempty"`
	Init  string          `json:"init,omitempty"`
	TTL   json.RawMessage `json:"ttl,omitempty"`
}

type cacheWire struct {
	Path string `json:"path"`
}

type probeWire struct {
	Kind             string          `json:"kind"`
	Command          []string        `json:"command,omitempty"`
	InitialDelay     json.RawMessage `json:"initial_delay,omitempty"`
	Period           json.RawMessage `json:"period,omitempty"`
	Timeout          json.RawMessage `json:"timeout,omitempty"`
	SuccessThreshold int             `json:"success_threshold,omitempty"`
	FailureThreshold int             `json:"failure_threshold,omitempty"`
}

func duration(raw json.RawMessage) (time.Duration, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return time.ParseDuration(text)
	}
	var ns int64
	if err := json.Unmarshal(raw, &ns); err != nil {
		return 0, fmt.Errorf("duration must be a Go duration string or nanoseconds: %w", err)
	}
	return time.Duration(ns), nil
}

func parseProbe(w *probeWire) (*ProbePolicy, error) {
	if w == nil {
		return nil, nil
	}
	id, err := duration(w.InitialDelay)
	if err != nil {
		return nil, err
	}
	period, err := duration(w.Period)
	if err != nil {
		return nil, err
	}
	timeout, err := duration(w.Timeout)
	if err != nil {
		return nil, err
	}
	p := ProbePolicy{Kind: w.Kind, Command: w.Command, InitialDelay: id, Period: period, Timeout: timeout, SuccessThreshold: w.SuccessThreshold, FailureThreshold: w.FailureThreshold}.Normalize()
	return &p, nil
}

func parsePreparation(w *preparationWire) (*Preparation, error) {
	if w == nil {
		return nil, nil
	}
	ttl, err := duration(w.TTL)
	if err != nil {
		return nil, err
	}
	p := &Preparation{Init: w.Init, TTL: ttl}
	if w.Cache != nil {
		p.Cache = &CacheScheme{Path: w.Cache.Path}
	}
	return p, nil
}

func Decode(r io.Reader) (Spec, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var w specWire
	if err := dec.Decode(&w); err != nil {
		return Spec{}, err
	}
	budget, err := duration(w.TerminationBudget)
	if err != nil {
		return Spec{}, fmt.Errorf("termination_budget: %w", err)
	}
	s := Spec{UID: w.UID, Generation: w.Generation, Name: w.Name, TerminationBudget: budget}
	for _, cw := range w.Containers {
		startup, err := parseProbe(cw.StartupProbe)
		if err != nil {
			return Spec{}, fmt.Errorf("%s startup_probe: %w", cw.Name, err)
		}
		ready, err := parseProbe(cw.ReadinessProbe)
		if err != nil {
			return Spec{}, fmt.Errorf("%s readiness_probe: %w", cw.Name, err)
		}
		prep, err := parsePreparation(cw.Preparation)
		if err != nil {
			return Spec{}, fmt.Errorf("%s preparation: %w", cw.Name, err)
		}
		s.Containers = append(s.Containers, Container{Name: cw.Name, Role: cw.Role, Command: cw.Command, Env: cw.Env, DependsOn: cw.DependsOn, Restart: cw.Restart, StartupProbe: startup, ReadinessProbe: ready, StopSignal: cw.StopSignal, StopWeight: cw.StopWeight, Preparation: prep})
	}
	if err := Validate(s); err != nil {
		return Spec{}, err
	}
	return s, nil
}

func Encode(w io.Writer, s Spec) error {
	if err := Validate(s); err != nil {
		return err
	}
	obj := map[string]any{"uid": s.UID, "generation": s.Generation, "name": s.Name, "termination_budget": s.TerminationBudget.String()}
	cs := make([]map[string]any, 0, len(s.Containers))
	for _, c := range s.Containers {
		m := map[string]any{"name": c.Name, "role": c.Role, "command": c.Command}
		if len(c.Env) > 0 {
			m["env"] = c.Env
		}
		if len(c.DependsOn) > 0 {
			m["depends_on"] = c.DependsOn
		}
		if c.Restart != "" {
			m["restart"] = c.Restart
		}
		if c.StopSignal != "" {
			m["stop_signal"] = c.StopSignal
		}
		if c.StopWeight != 0 {
			m["stop_weight"] = c.StopWeight
		}
		for key, p := range map[string]*ProbePolicy{"startup_probe": c.StartupProbe, "readiness_probe": c.ReadinessProbe} {
			if p != nil {
				m[key] = map[string]any{"kind": p.Kind, "command": p.Command, "initial_delay": p.InitialDelay.String(), "period": p.Period.String(), "timeout": p.Timeout.String(), "success_threshold": p.SuccessThreshold, "failure_threshold": p.FailureThreshold}
			}
		}
		if c.Preparation != nil {
			prep := map[string]any{"init": c.Preparation.Init, "ttl": c.Preparation.TTL.String()}
			if c.Preparation.Cache != nil {
				prep["cache"] = map[string]any{"path": c.Preparation.Cache.Path}
			}
			m["preparation"] = prep
		}
		cs = append(cs, m)
	}
	obj["containers"] = cs
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(obj)
}

// ParseCommand supports compact fixtures without invoking a shell parser.
func ParseCommand(s string) ([]string, error) {
	var out []string
	var b strings.Builder
	quote := rune(0)
	escaped := false
	flush := func() {
		if b.Len() > 0 {
			out = append(out, b.String())
			b.Reset()
		}
	}
	for _, r := range s {
		if escaped {
			b.WriteRune(r)
			escaped = false
			continue
		}
		if r == '\\' {
			escaped = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				b.WriteRune(r)
			}
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			continue
		}
		if r == ' ' || r == '\t' || r == '\n' {
			flush()
			continue
		}
		b.WriteRune(r)
	}
	if escaped || quote != 0 {
		return nil, fmt.Errorf("unterminated command near %s", strconv.Quote(b.String()))
	}
	flush()
	if len(out) == 0 {
		return nil, fmt.Errorf("empty command")
	}
	return out, nil
}
