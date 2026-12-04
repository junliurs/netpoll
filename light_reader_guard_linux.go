package netpoll

import (
	"math/bits"
	"sync/atomic"
	"time"
)

// An odd phase identifies the callback that currently owns this epoll. An even
// phase means the reader has reclaimed it. Only the winner of the phase CAS
// may touch the batch or dispatch policy. A displaced reader can only retire.
type lightReaderGuard struct {
	phase         atomic.Uint64
	sleeping      atomic.Bool
	wake          chan struct{}
	deadline      time.Time // owner-only budget for a batch or a sampled callback
	slowProbes    uint8
	skip, backoff int
}

const (
	lightBatchBudget    = 100 * time.Microsecond
	lightStallInterval  = 500 * time.Microsecond
	lightReaderReplaced = ^uint64(0)
)

func (g *lightReaderGuard) begin(p *defaultPoll, h *readerHandoff) bool {
	phase := g.phase.Load()
	if phase == lightReaderReplaced {
		return false
	}
	if g.skip > 0 {
		g.skip--
		return false
	}
	if g.wake == nil {
		g.wake = make(chan struct{}, 1)
		go g.watch(p, h)
	}
	// Multiple ready connections share the existing batch budget. Sample
	// one in sixteen isolated frames until a slow probe calls for closer
	// observation. Every direct callback still participates in the watchdog.
	if p.staged.count != 0 || g.slowProbes != 0 || (phase/2)%16 == 0 {
		g.deadline = time.Now().Add(lightBatchBudget)
	} else {
		g.deadline = time.Time{}
	}
	return true
}

func (g *lightReaderGuard) watch(p *defaultPoll, h *readerHandoff) {
	ticker := time.NewTicker(lightStallInterval)
	defer ticker.Stop()
	previous := g.phase.Load()
	for {
		select {
		case <-h.done:
			return
		case <-ticker.C:
		}
		phase := g.phase.Load()
		if phase != previous {
			previous = phase
			continue
		}
		if phase != lightReaderReplaced && phase&1 != 0 {
			if g.phase.CompareAndSwap(phase, lightReaderReplaced) {
				g.observe(true)
				p.staged.drainLight(true)
				if diagEnabled {
					frameDiagnostics.lightTakeovers.Add(1)
				}
				go h.run(p, true)
			}
			continue
		}
		// Publish the intent to sleep before rechecking progress. A reader
		// starting after this check leaves a wakeup even if we haven't parked.
		g.sleeping.Store(true)
		if g.phase.Load() == phase {
			ticker.Stop()
			select {
			case <-h.done:
				return
			case <-g.wake:
			}
			ticker.Reset(lightStallInterval)
		}
		g.sleeping.Store(false)
		previous = g.phase.Load()
	}
}

// Only the epoll owner updates this history, including during takeover.
func (g *lightReaderGuard) observe(overBudget bool) {
	g.slowProbes <<= 1
	if !overBudget {
		g.backoff = 0
		return
	}
	g.slowProbes |= 1
	// Schedule intervening frames on workers only if most recent probes
	// are slow. A short burst of preemptions should not sideline a fast
	// listener for thousands of requests. Takeovers always proceed.
	if bits.OnesCount8(g.slowProbes) < 6 {
		return
	}
	if g.backoff == 0 {
		g.backoff = 16
	} else if g.backoff < 4096 {
		g.backoff *= 4
	}
	g.skip = g.backoff
}

// Publish a separate phase for each callback. The watchdog may run the
// unstarted siblings if this callback waits for one of them.
func (g *lightReaderGuard) serve(p *defaultPoll, job stagedRequest) (replaced bool) {
	phase, deadline := g.phase.Load()+1, g.deadline
	first := true
	for {
		g.phase.Store(phase)
		if g.sleeping.Load() {
			select {
			case g.wake <- struct{}{}:
			default:
			}
		}
		if diagEnabled {
			frameDiagnostics.lightDirect.Add(1)
			frameDiagnostics.inlineEligible.Add(1)
			frameDiagnostics.inlineComplete.Add(1)
		}
		job.conn.serveLightFrame(job.request)
		if !g.phase.CompareAndSwap(phase, phase+1) {
			g.phase.Store(phase + 1)
			return true
		}
		if !deadline.IsZero() {
			late := !time.Now().Before(deadline)
			if first {
				g.observe(late)
				if late && diagEnabled {
					frameDiagnostics.lightOverBudget.Add(1)
				}
			}
			if late {
				p.staged.drainLight(true)
				return false
			}
		}
		if p.staged.count == 0 {
			return false
		}
		job = p.staged.nextDirect()
		if job.conn == nil {
			return false
		}
		first = false
		phase += 2
	}
}

// Select the next still-complete frame in arrival order while the reader
// owns the batch. A final read on HUP may have changed eligibility.
func (b *stagedBatch) nextDirect() stagedRequest {
	for b.count > 0 {
		job := b.light[0]
		b.count--
		copy(b.light[:b.count], b.light[1:b.count+1])
		b.light[b.count] = stagedRequest{}
		if job.conn.IsActive() && job.conn.canServeLight() {
			if diagEnabled {
				frameDiagnostics.batchLightInline.Add(1)
			}
			return job
		}
		if diagEnabled {
			frameDiagnostics.batchLightWorker.Add(1)
		}
		job.conn.submitLocked(connectionWork{request: job.request})
	}
	return stagedRequest{}
}
