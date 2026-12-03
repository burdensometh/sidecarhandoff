package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

// CacheLoader reads a local cache record. os.ReadFile is used when nil.
type CacheLoader func(path string) ([]byte, error)

// CacheRecord is the qualification a local cache holds for one pod run. A
// record only qualifies the run it names (pod UID and generation); records
// written for older runs are stale and never fill a later run's vacancy.
type CacheRecord struct {
	UID        string    `json:"uid"`
	Generation int64     `json:"generation"`
	ValidUntil time.Time `json:"valid_until,omitempty"`
}

// SchemeReport describes one preparation scheme at a moment in time: valid
// (it currently qualifies the run), pending (it may still qualify), or
// failed/lapsed with a reason.
type SchemeReport struct {
	Scheme  string `json:"scheme"`
	Valid   bool   `json:"valid"`
	Pending bool   `json:"pending,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

// GateReport is the combined preparation decision for one consumer. Open
// means at least one scheme currently qualifies the run. Hopeless means no
// scheme qualifies and none can still qualify, so Reasons lists every
// scheme's failure.
type GateReport struct {
	Container string         `json:"container"`
	Open      bool           `json:"open"`
	Hopeless  bool           `json:"hopeless"`
	Schemes   []SchemeReport `json:"schemes"`
}

// Reasons returns every non-qualifying scheme's reason in stable scheme
// order, so a hopeless gate reports all causes, not just the first.
func (g GateReport) Reasons() []string {
	var out []string
	for _, s := range g.Schemes {
		if !s.Valid && s.Reason != "" {
			out = append(out, s.Reason)
		}
	}
	return out
}

// EvaluatePreparation decides whether the preparation declared by c is
// qualified for the pod's current run. The decision is a pure function of
// the pod state, the cache record on disk, and now, so a reopened
// coordinator reaches the same conclusion as the one that wrote the ledger.
func EvaluatePreparation(pod *state.PodState, c plan.Container, load CacheLoader, now time.Time) GateReport {
	report := GateReport{Container: c.Name}
	prep := c.Preparation
	if prep == nil {
		report.Open = true
		return report
	}
	cache := evalCacheScheme(prep.Cache, pod.UID, pod.Generation, load, now)
	init := evalInitScheme(pod, prep.Init, prep.TTL, now)
	report.Schemes = []SchemeReport{cache, init}
	for _, s := range report.Schemes {
		if s.Valid {
			report.Open = true
		}
	}
	if !report.Open {
		report.Hopeless = !cache.Pending && !init.Pending
	}
	return report
}

func evalCacheScheme(cache *plan.CacheScheme, uid string, generation int64, load CacheLoader, now time.Time) SchemeReport {
	rep := SchemeReport{Scheme: "cache"}
	if cache == nil || cache.Path == "" {
		rep.Reason = "cache: no cache path configured"
		return rep
	}
	if load == nil {
		load = os.ReadFile
	}
	data, err := load(cache.Path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			rep.Reason = fmt.Sprintf("cache: no qualification record at %s", cache.Path)
		} else {
			rep.Reason = fmt.Sprintf("cache: qualification record at %s unreadable: %v", cache.Path, err)
		}
		return rep
	}
	var rec CacheRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		rep.Reason = fmt.Sprintf("cache: qualification record at %s unreadable: %v", cache.Path, err)
		return rep
	}
	if rec.UID == "" || rec.Generation < 1 {
		rep.Reason = fmt.Sprintf("cache: qualification at %s has no run identity", cache.Path)
		return rep
	}
	if rec.UID != uid || rec.Generation != generation {
		rep.Reason = fmt.Sprintf("cache: qualification at %s belongs to run %s/%d, not %s/%d", cache.Path, rec.UID, rec.Generation, uid, generation)
		return rep
	}
	if !rec.ValidUntil.IsZero() && !now.Before(rec.ValidUntil) {
		rep.Reason = fmt.Sprintf("cache: qualification at %s expired at %s", cache.Path, rec.ValidUntil.Format(time.RFC3339Nano))
		return rep
	}
	rep.Valid = true
	return rep
}

func evalInitScheme(pod *state.PodState, name string, ttl time.Duration, now time.Time) SchemeReport {
	rep := SchemeReport{Scheme: "init"}
	cs := pod.Containers[name]
	if cs == nil {
		rep.Reason = fmt.Sprintf("init: container %s missing from pod state", name)
		return rep
	}
	if cs.Phase != state.ContainerTerminated {
		// Waiting, running, or lost: the init container may still qualify
		// this run, so the scheme is pending rather than failed.
		rep.Pending = true
		return rep
	}
	if cs.LastExit == nil {
		rep.Reason = fmt.Sprintf("init: container %s terminated without a receipt", name)
		return rep
	}
	if cs.LastExit.ExitCode != 0 {
		if cs.LastExit.Signal != "" {
			rep.Reason = fmt.Sprintf("init: container %s exited %d (%s)", name, cs.LastExit.ExitCode, cs.LastExit.Signal)
		} else {
			rep.Reason = fmt.Sprintf("init: container %s exited %d", name, cs.LastExit.ExitCode)
		}
		return rep
	}
	if ttl > 0 {
		until := cs.StoppedAt.Add(ttl)
		if !now.Before(until) {
			rep.Reason = fmt.Sprintf("init: qualification from %s expired at %s", name, until.Format(time.RFC3339Nano))
			return rep
		}
	}
	rep.Valid = true
	return rep
}
