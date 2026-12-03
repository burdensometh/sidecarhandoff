package records

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"sidecarhandoff/state"
)

const CurrentVersion = 2

type Envelope struct {
	Version  int             `json:"version"`
	Previous string          `json:"previous,omitempty"`
	Event    state.Event     `json:"event"`
	Checksum string          `json:"checksum"`
	Meta     json.RawMessage `json:"meta,omitempty"`
}

func checksum(version int, previous string, event state.Event, meta json.RawMessage) (string, error) {
	body := struct {
		Version  int             `json:"version"`
		Previous string          `json:"previous,omitempty"`
		Event    state.Event     `json:"event"`
		Meta     json.RawMessage `json:"meta,omitempty"`
	}{version, previous, event, meta}
	b, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

type Ledger struct {
	mu           sync.Mutex
	path         string
	f            *os.File
	last         string
	lastSequence uint64
}

type OpenResult struct {
	Ledger         *Ledger
	Events         []state.Event
	RepairedTail   bool
	BytesDiscarded int64
}

func Open(path string) (*OpenResult, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	lines := bytes.Split(data, []byte("\n"))
	offset := int64(0)
	validEnd := int64(0)
	last := ""
	var events []state.Event
	repaired := false
	for i, line := range lines {
		lineStart := offset
		offset += int64(len(line)) + 1
		if len(bytes.TrimSpace(line)) == 0 {
			if i == len(lines)-1 || i == len(lines)-2 {
				validEnd = lineStart + int64(len(line))
				continue
			}
			f.Close()
			return nil, fmt.Errorf("blank ledger line %d", i+1)
		}
		var env Envelope
		if err := json.Unmarshal(line, &env); err != nil {
			if i == len(lines)-1 || i == len(lines)-2 {
				repaired = true
				validEnd = lineStart
				break
			}
			f.Close()
			return nil, fmt.Errorf("corrupt ledger line %d: %w", i+1, err)
		}
		want, err := checksum(env.Version, env.Previous, env.Event, env.Meta)
		if err != nil {
			f.Close()
			return nil, err
		}
		if env.Version != CurrentVersion || env.Checksum != want || env.Previous != last {
			f.Close()
			return nil, fmt.Errorf("ledger integrity failure at line %d", i+1)
		}
		if len(events) > 0 && env.Event.Sequence != events[len(events)-1].Sequence+1 {
			f.Close()
			return nil, fmt.Errorf("ledger sequence gap at line %d", i+1)
		}
		events = append(events, env.Event)
		last = env.Checksum
		validEnd = lineStart + int64(len(line)) + 1
	}
	if repaired {
		if err = f.Truncate(validEnd); err != nil {
			f.Close()
			return nil, err
		}
	}
	if _, err = f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	l := &Ledger{path: path, f: f, last: last}
	if len(events) > 0 {
		l.lastSequence = events[len(events)-1].Sequence
	}
	return &OpenResult{Ledger: l, Events: events, RepairedTail: repaired, BytesDiscarded: int64(len(data)) - validEnd}, nil
}

func (l *Ledger) Append(e state.Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return errors.New("ledger closed")
	}
	if e.Sequence != l.lastSequence+1 {
		return fmt.Errorf("append sequence %d after %d", e.Sequence, l.lastSequence)
	}
	env := Envelope{Version: CurrentVersion, Previous: l.last, Event: e}
	sum, err := checksum(env.Version, env.Previous, env.Event, nil)
	if err != nil {
		return err
	}
	env.Checksum = sum
	b, err := json.Marshal(env)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if _, err = l.f.Write(b); err != nil {
		return err
	}
	if err = l.f.Sync(); err != nil {
		return err
	}
	l.last = sum
	l.lastSequence = e.Sequence
	return nil
}

func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	return err
}
func (l *Ledger) Path() string { return l.path }

func Replay(initial *state.PodState, events []state.Event) (*state.PodState, error) {
	p := initial.Clone()
	for _, e := range events {
		if err := state.Apply(p, e); err != nil {
			return nil, fmt.Errorf("replay event %d: %w", e.Sequence, err)
		}
	}
	p.Replaying = false
	return p, nil
}

type Snapshot struct {
	Version   int             `json:"version"`
	WrittenAt time.Time       `json:"written_at"`
	State     *state.PodState `json:"state"`
	Checksum  string          `json:"checksum"`
}

func WriteSnapshot(path string, p *state.PodState) error {
	if p == nil {
		return errors.New("nil snapshot state")
	}
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	h := sha256.Sum256(body)
	s := Snapshot{Version: CurrentVersion, WrittenAt: time.Now().UTC(), State: p.Clone(), Checksum: hex.EncodeToString(h[:])}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp." + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err = os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func ReadSnapshot(path string) (*state.PodState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s Snapshot
	if err = json.Unmarshal(data, &s); err != nil {
		return nil, err
	}
	if s.Version != CurrentVersion {
		return nil, fmt.Errorf("snapshot version %d", s.Version)
	}
	body, err := json.Marshal(s.State)
	if err != nil {
		return nil, err
	}
	h := sha256.Sum256(body)
	if hex.EncodeToString(h[:]) != s.Checksum {
		return nil, errors.New("snapshot checksum mismatch")
	}
	if err = s.State.Validate(); err != nil {
		return nil, err
	}
	return s.State, nil
}

type V1Event struct {
	Seq       uint64 `json:"seq"`
	Time      string `json:"time"`
	Container string `json:"container,omitempty"`
	Action    string `json:"action"`
	Attempt   int64  `json:"attempt,omitempty"`
	PID       int    `json:"pid,omitempty"`
	ExitCode  int    `json:"exit_code,omitempty"`
}

func ReadV1(r io.Reader) ([]V1Event, error) {
	s := bufio.NewScanner(r)
	var out []V1Event
	line := 0
	for s.Scan() {
		line++
		if strings.TrimSpace(s.Text()) == "" {
			continue
		}
		var e V1Event
		if err := json.Unmarshal(s.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("v1 line %d: %w", line, err)
		}
		if e.Seq == 0 || e.Action == "" {
			return nil, fmt.Errorf("v1 line %d missing fields", line)
		}
		out = append(out, e)
	}
	return out, s.Err()
}

func MigrateV1(events []V1Event, podUID string, generation int64) ([]state.Event, error) {
	var out []state.Event
	for _, old := range events {
		at, err := time.Parse(time.RFC3339Nano, old.Time)
		if err != nil {
			return nil, fmt.Errorf("v1 event %d time: %w", old.Seq, err)
		}
		e := state.Event{Sequence: uint64(len(out) + 1), At: at, Container: old.Container}
		id := state.Identity{PodUID: podUID, PodGeneration: generation, Container: old.Container, Attempt: old.Attempt}
		switch old.Action {
		case "created":
			e.Type = state.EventPodCreated
		case "started":
			e.Type = state.EventAttemptStarted
			e.Identity = &id
			e.Payload = mustJSON(state.StartPayload{PID: old.PID})
		case "ready":
			e.Type = state.EventContainerReady
			e.Identity = &id
		case "exited":
			e.Type = state.EventExitObserved
			e.Identity = &id
			e.Payload = mustJSON(state.ExitReceipt{Identity: id, ExitCode: old.ExitCode, ObservedAt: at})
		default:
			return nil, fmt.Errorf("unsupported v1 action %q", old.Action)
		}
		out = append(out, e)
	}
	return out, nil
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
