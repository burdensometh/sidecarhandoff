package records

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sidecarhandoff/state"
	"sort"
	"time"
)

type Summary struct {
	FirstSequence uint64                  `json:"first_sequence"`
	LastSequence  uint64                  `json:"last_sequence"`
	Count         int                     `json:"count"`
	ByType        map[state.EventType]int `json:"by_type"`
	ByContainer   map[string]int          `json:"by_container"`
	FirstAt       time.Time               `json:"first_at"`
	LastAt        time.Time               `json:"last_at"`
	ChainHead     string                  `json:"chain_head"`
}

func Summarize(events []state.Event) Summary {
	s := Summary{Count: len(events), ByType: map[state.EventType]int{}, ByContainer: map[string]int{}}
	for i, e := range events {
		if i == 0 {
			s.FirstSequence = e.Sequence
			s.FirstAt = e.At
		}
		s.LastSequence = e.Sequence
		s.LastAt = e.At
		s.ByType[e.Type]++
		name := e.Container
		if e.Identity != nil {
			name = e.Identity.Container
		}
		if name != "" {
			s.ByContainer[name]++
		}
	}
	return s
}

type IndexEntry struct {
	Sequence uint64          `json:"sequence"`
	Offset   int64           `json:"offset"`
	At       time.Time       `json:"at"`
	Type     state.EventType `json:"type"`
}

func BuildIndex(ledgerPath, indexPath string, stride int) ([]IndexEntry, error) {
	if stride < 1 {
		return nil, fmt.Errorf("stride must be positive")
	}
	f, err := os.Open(ledgerPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	offset := int64(0)
	line := 0
	var entries []IndexEntry
	for scanner.Scan() {
		line++
		raw := append([]byte(nil), scanner.Bytes()...)
		if len(raw) == 0 {
			offset++
			continue
		}
		var env Envelope
		if err = json.Unmarshal(raw, &env); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if (line-1)%stride == 0 {
			entries = append(entries, IndexEntry{Sequence: env.Event.Sequence, Offset: offset, At: env.Event.At, Type: env.Event.Type})
		}
		offset += int64(len(raw)) + 1
	}
	if err = scanner.Err(); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(indexPath), 0o755); err != nil {
		return nil, err
	}
	tmp := indexPath + ".tmp"
	if err = os.WriteFile(tmp, data, 0o644); err != nil {
		return nil, err
	}
	if err = os.Rename(tmp, indexPath); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	return entries, nil
}

func EventsAfter(events []state.Event, sequence uint64) []state.Event {
	i := sort.Search(len(events), func(i int) bool { return events[i].Sequence > sequence })
	return append([]state.Event(nil), events[i:]...)
}
func VerifyContiguous(events []state.Event, start uint64) error {
	want := start
	for i, e := range events {
		if e.Sequence != want {
			return fmt.Errorf("event index %d has sequence %d, want %d", i, e.Sequence, want)
		}
		if i > 0 && e.At.Before(events[i-1].At) {
			return fmt.Errorf("event %d moves time backwards", e.Sequence)
		}
		want++
	}
	return nil
}
