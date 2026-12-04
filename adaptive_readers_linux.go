package netpoll

import (
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxAutoReaders = 2
	readerWindow   = 250 * time.Millisecond
)

type adaptiveReaders struct {
	// Only the current epoll owner advances these, before transferring turn.
	sequence, lastQueueSample uint32
	target, inHandler         atomic.Int32
	// Sample one eligible frame in 16. Each outcome goes into one bucket.
	worker, busy, first, second atomic.Uint64
	queueWaits                  atomic.Uint64

	retire     chan struct{}
	mu         sync.Mutex
	live       int // additional goroutines, including former owners still in user code
	totals     readerPressure
	ticks      [maxAutoReaders + 1]uint64
	ups, downs uint64
}

// A successful handoff starts the handler on the former reader. Each transfer
// must have a ready receiver, even when the policy has just granted a new slot.
func (h *readerHandoff) dispatchAdaptive(job stagedRequest) bool {
	a := h.auto
	a.sequence++
	sample := a.sequence%16 == 0
	target := a.target.Load()
	// When natural worker fallbacks dry up, keep a sparse reference sample.
	probe := sample && a.sequence-a.lastQueueSample >= 64
	if target > 0 && !probe {
		active := a.inHandler.Add(1)
		if active <= target {
			select {
			case h.turn <- struct{}{}:
				if sample {
					if active == 2 {
						a.second.Add(1)
					} else {
						a.first.Add(1)
					}
				}
				if diagEnabled {
					frameDiagnostics.readerHandoff.Add(1)
				}
				job.conn.runWorkerTask(connectionWork{request: job.request})
				a.inHandler.Add(-1)
				return true
			default:
			}
		}
		a.inHandler.Add(-1)
		if sample {
			a.busy.Add(1)
		}
		if diagEnabled {
			frameDiagnostics.readerBusy.Add(1)
		}
	} else if sample {
		a.worker.Add(1)
	}
	if sample {
		a.lastQueueSample = a.sequence
		job.conn.frames.queueWaits = &a.queueWaits
		job.conn.frames.queuedAt = time.Now()
	}
	job.conn.submitLocked(connectionWork{request: job.request})
	return false
}

type readerPressure struct {
	eligible, busy, second, starts, slow uint64
}

func (p *readerPressure) add(w readerPressure) {
	p.eligible += w.eligible
	p.busy += w.busy
	p.second += w.second
	p.starts += w.starts
	p.slow += w.slow
}

type readerPolicy struct {
	hot, windows int
	recent       readerPressure
}

func (s *readerPolicy) next(level int, w readerPressure) int {
	s.recent.add(w)
	s.windows++
	late := w.starts >= 4 && w.slow >= 2 && w.slow*8 >= w.starts
	needsSlot := level == 0 || (w.busy > 0 && w.busy*8 >= w.eligible)
	if level < maxAutoReaders && late && needsSlot {
		s.hot++
		if s.hot == 2 {
			*s = readerPolicy{}
			return level + 1
		}
	} else {
		s.hot = 0
	}
	if s.windows == 8 {
		total := s.recent
		s.windows, s.recent = 0, readerPressure{}
		quiet := total.eligible < 8
		fastWorkers := total.starts >= 8 && total.slow*16 <= total.starts
		spare := level == 1 || total.second*4 <= total.eligible
		// A mostly unused second slot can be withdrawn even if the sparse
		// reference probes caught a slow worker. Keep the first slot for it.
		rareSecond := level == 2 && total.second*8 <= total.eligible && total.busy*64 <= total.eligible
		if level > 0 && (quiet || rareSecond || (fastWorkers && spare)) {
			*s = readerPolicy{}
			return level - 1
		}
	}
	return level
}

func (h *readerHandoff) controlReaders(p *defaultPoll) {
	a := h.auto
	ticker := time.NewTicker(readerWindow)
	defer ticker.Stop()
	var policy readerPolicy
	level := 0
	for {
		select {
		case <-h.done:
			return
		case <-ticker.C:
			q := a.queueWaits.Swap(0)
			w := readerPressure{busy: a.busy.Swap(0), second: a.second.Swap(0), starts: uint64(uint32(q)), slow: q >> 32}
			w.eligible = w.busy + w.second + a.first.Swap(0) + a.worker.Swap(0)
			next := policy.next(level, w)
			if diagEnabled {
				a.mu.Lock()
				a.totals.add(w)
				a.ticks[level]++
				a.mu.Unlock()
			}
			if next != level {
				h.resize(p, next)
				level = next
			}
		}
	}
}

func (h *readerHandoff) resize(p *defaultPoll, level int) {
	a := h.auto
	a.mu.Lock()
	defer a.mu.Unlock()
	old := int(a.target.Swap(int32(level)))
	if level > old {
		a.ups++
	} else {
		a.downs++
	}
	for a.live < level {
		a.live++
		go h.run(p, false)
	}
	for i := level; i < a.live; i++ {
		select {
		case a.retire <- struct{}{}:
		default:
		}
	}
}

// Only a goroutine waiting for a turn may retire. A delayed handler checks
// the same channel after returning, so it cannot release the last epoll owner.
func (h *readerHandoff) awaitAdaptiveTurn() bool {
	a := h.auto
	for {
		select {
		case <-h.done:
			return false
		case <-h.turn:
			return true
		case <-a.retire:
			a.mu.Lock()
			retire := a.live > int(a.target.Load())
			if retire {
				a.live--
			}
			a.mu.Unlock()
			if retire {
				return false
			}
		}
	}
}

var diagnosticReaderPollers sync.Map

func init() {
	if !diagEnabled {
		return
	}
	appendReaderDiagnostics = func(values map[string]uint64) {
		diagnosticReaderPollers.Range(func(k, v any) bool {
			a := k.(*adaptiveReaders)
			key := "auto_fd_" + strconv.Itoa(v.(int)) + "_"
			a.mu.Lock()
			values[key+"target"] = uint64(a.target.Load())
			values[key+"live"] = uint64(a.live)
			values[key+"up"], values[key+"down"] = a.ups, a.downs
			values[key+"samples"], values[key+"busy"], values[key+"second"] = a.totals.eligible, a.totals.busy, a.totals.second
			values[key+"worker_starts"], values[key+"late"] = a.totals.starts, a.totals.slow
			for level, count := range a.ticks {
				values[key+"windows_"+strconv.Itoa(level)] = count
			}
			a.mu.Unlock()
			return true
		})
	}
}
