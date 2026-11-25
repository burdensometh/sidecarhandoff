package probe

import (
	"container/heap"
	"context"
	"errors"
	"sidecarhandoff/plan"
	"sidecarhandoff/state"
	"sync"
	"time"
)

type Ticket struct {
	Identity state.Identity   `json:"identity"`
	Kind     string           `json:"kind"`
	Policy   plan.ProbePolicy `json:"policy"`
	Due      time.Time        `json:"due"`
	ordinal  uint64
	index    int
}
type ticketHeap []*Ticket

func (h ticketHeap) Len() int { return len(h) }
func (h ticketHeap) Less(i, j int) bool {
	if h[i].Due.Equal(h[j].Due) {
		return h[i].ordinal < h[j].ordinal
	}
	return h[i].Due.Before(h[j].Due)
}
func (h ticketHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *ticketHeap) Push(v any)   { t := v.(*Ticket); t.index = len(*h); *h = append(*h, t) }
func (h *ticketHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	t.index = -1
	*h = old[:n-1]
	return t
}

type Wheel struct {
	mu     sync.Mutex
	clock  Clock
	runner Runner
	queue  ticketHeap
	next   uint64
	byKey  map[string]*Ticket
	wake   chan struct{}
	out    chan Observation
	closed chan struct{}
	once   sync.Once
}

func NewWheel(clock Clock, runner Runner) *Wheel {
	if clock == nil {
		clock = RealClock{}
	}
	if runner == nil {
		runner = DefaultRunner{}
	}
	w := &Wheel{clock: clock, runner: runner, byKey: map[string]*Ticket{}, wake: make(chan struct{}, 1), out: make(chan Observation, 64), closed: make(chan struct{})}
	heap.Init(&w.queue)
	return w
}
func wheelKey(id state.Identity, kind string) string { return id.String() + "/" + kind }
func (w *Wheel) Schedule(id state.Identity, kind string, p plan.ProbePolicy, due time.Time) error {
	if !id.Valid() {
		return errors.New("invalid identity")
	}
	if kind != "startup" && kind != "readiness" {
		return errors.New("invalid kind")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	key := wheelKey(id, kind)
	if existing := w.byKey[key]; existing != nil {
		existing.Policy = p.Normalize()
		existing.Due = due
		heap.Fix(&w.queue, existing.index)
	} else {
		w.next++
		t := &Ticket{Identity: id, Kind: kind, Policy: p.Normalize(), Due: due, ordinal: w.next}
		heap.Push(&w.queue, t)
		w.byKey[key] = t
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return nil
}
func (w *Wheel) Cancel(id state.Identity, kind string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	key := wheelKey(id, kind)
	t := w.byKey[key]
	if t == nil {
		return false
	}
	heap.Remove(&w.queue, t.index)
	delete(w.byKey, key)
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return true
}
func (w *Wheel) Len() int                         { w.mu.Lock(); defer w.mu.Unlock(); return len(w.queue) }
func (w *Wheel) Observations() <-chan Observation { return w.out }
func (w *Wheel) Close()                           { w.once.Do(func() { close(w.closed) }) }
func (w *Wheel) Run(ctx context.Context) {
	defer close(w.out)
	for {
		w.mu.Lock()
		if len(w.queue) == 0 {
			w.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-w.closed:
				return
			case <-w.wake:
				continue
			}
		}
		next := w.queue[0]
		delay := next.Due.Sub(w.clock.Now())
		w.mu.Unlock()
		if delay > 0 {
			select {
			case <-ctx.Done():
				return
			case <-w.closed:
				return
			case <-w.wake:
				continue
			case <-w.clock.After(delay):
			}
		}
		w.mu.Lock()
		if len(w.queue) == 0 || w.queue[0] != next {
			w.mu.Unlock()
			continue
		}
		heap.Pop(&w.queue)
		delete(w.byKey, wheelKey(next.Identity, next.Kind))
		w.mu.Unlock()
		probeCtx, cancel := context.WithTimeout(ctx, next.Policy.Timeout)
		ok, msg := w.runner.Run(probeCtx, next.Policy)
		cancel()
		obs := Observation{Identity: next.Identity, Kind: next.Kind, Success: ok, Message: msg, At: w.clock.Now()}
		select {
		case w.out <- obs:
		case <-ctx.Done():
			return
		case <-w.closed:
			return
		}
	}
}
