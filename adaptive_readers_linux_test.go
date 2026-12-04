package netpoll

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestAdaptiveReaderSettings(t *testing.T) {
	for input, want := range map[string]int{"": autoStandbyReaders, "auto": autoStandbyReaders, "0": 0, "1": 1, "2": 2, "8": 8, "-1": 0, "9": 0, "bad": 0} {
		if got := parseStandbyReaders(input); got != want {
			t.Errorf("parseStandbyReaders(%q) = %d, want %d", input, got, want)
		}
	}
}

func TestAdaptiveReaderPressure(t *testing.T) {
	var policy readerPolicy
	level := 0
	apply := func(w readerPressure, windows, want int) {
		t.Helper()
		for i := 0; i < windows; i++ {
			level = policy.next(level, w)
		}
		if level != want {
			t.Fatalf("after %d windows %+v: level %d, want %d", windows, w, level, want)
		}
	}
	wait := readerPressure{eligible: 64, starts: 32, slow: 8}
	apply(readerPressure{}, 12, 0)
	apply(wait, 1, 0)
	apply(wait, 1, 1)
	apply(wait, 8, 1) // workers waited, but a second reader would not have helped
	wait.busy = 16
	apply(wait, 2, 2)
	cheap := readerPressure{eligible: 64, starts: 16, second: 32}
	apply(cheap, 8, 2) // good latency after a handoff, both slots in use
	cheap.second = 1
	apply(cheap, 7, 2)
	apply(cheap, 1, 1)
	apply(readerPressure{}, 8, 0)
	apply(wait, 4, 2)
	apply(readerPressure{eligible: 64, second: 4, starts: 10, slow: 3}, 8, 1)
}

// A former owner can still be in a handler when the target shrinks and rises
// again. Retire only on return and count that goroutine against the new cap.
func TestAdaptiveReaderRetirement(t *testing.T) {
	a := &adaptiveReaders{retire: make(chan struct{}, maxAutoReaders), live: 2}
	a.target.Store(2)
	h := &readerHandoff{auto: a, turn: make(chan struct{}), done: make(chan struct{})}
	h.resize(nil, 0)
	h.resize(nil, 2)
	entered := make(chan bool, 1)
	go func() { entered <- h.awaitAdaptiveTurn() }()
	select {
	case h.turn <- struct{}{}:
	case <-time.After(time.Second):
		t.Fatal("re-enabled standby retired")
	}
	if !<-entered {
		t.Fatal("lost ownership")
	}
	h.resize(nil, 0)
	if h.awaitAdaptiveTurn() || h.awaitAdaptiveTurn() || a.live != 0 {
		t.Fatal("standbys failed to retire")
	}
	close(h.done)
	if h.awaitAdaptiveTurn() {
		t.Fatal("closed poller accepted a turn")
	}
}

func TestAdaptiveReaderQueueSample(t *testing.T) {
	var waits atomic.Uint64
	f := frameAdmission{queuedAt: time.Now().Add(-2 * readerQueueBudget), queueWaits: &waits}
	f.observeWorkerStart()
	if f.queueWaits != nil || waits.Load() != 1<<32|1 {
		t.Fatal("worker queue sample lost or retained")
	}
}
