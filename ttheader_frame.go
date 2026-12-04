//go:build !windows

package netpoll

import (
	"encoding/binary"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

const useTTHeaderListener = -1

var ttHeaderFramePort = listenerPort("NETPOLL_TTHEADER_FRAME_PORT")

// An omitted port follows the server option, even on ephemeral listeners.
// An explicit zero disables the feature, and a positive port selects it.
func listenerPort(name string) int {
	value := os.Getenv(name)
	if value == "" {
		return useTTHeaderListener
	}
	port, err := strconv.Atoi(value)
	if err != nil || port < 1 || port > 65535 {
		return 0
	}
	return port
}

// A staged connection retains processing ownership until its callback finishes
// or the normal worker takes over.
type stagedRequest struct {
	conn    *connection
	request OnRequest
}

type stagedBatch struct {
	stagedRequest
	light [3]stagedRequest
	count int
}

type frameAdmission struct {
	stageOnPoller  bool
	inlineComplete bool
	pending        atomic.Pointer[partialFrame]
	// wantTotal is the parsed frame length. It is guarded by the connection
	// processing lock and cleared after each onRequest consumes a frame.
	wantTotal int
	// phaseSampled and the timestamps are guarded by the processing lock and
	// only written when NETPOLL_PHASE_SAMPLE_EVERY selects the request.
	phaseSampled bool
	phaseReadyAt int64
	// The processing lock transfers both fields to the selected worker/runner.
	queuedAt   time.Time
	queueWaits *atomic.Uint64
}

// markFrameReady starts one sampled phase record when a complete frame is
// admitted. The worker/inline path records and clears it.
func (c *connection) markFrameReady() {
	if phaseSampleEvery == 0 || c.frames == nil || c.frames.phaseSampled {
		return
	}
	if phaseSample() {
		c.frames.phaseSampled = true
		c.frames.phaseReadyAt = time.Now().UnixNano()
	}
}

// Move the sampled start into the task. A later owner can mark another
// frame as soon as processing is transferred, including from a partial frame.
func (c *connection) takeFramePhase() int64 {
	f := c.frames
	if f == nil || !f.phaseSampled {
		return 0
	}
	now := time.Now().UnixNano()
	recordPhase(&phaseReadyToStartCount, &phaseReadyToStartSum, &phaseReadyToStartMax, time.Duration(now-f.phaseReadyAt))
	f.phaseSampled, f.phaseReadyAt = false, 0
	return now
}

func finishFramePhase(start, handlerDone int64, inline bool) {
	now := time.Now().UnixNano()
	if handlerDone != 0 {
		recordPhase(&phaseStartToHandlerCount, &phaseStartToHandlerSum, &phaseStartToHandlerMax, time.Duration(handlerDone-start))
		recordPhase(&phaseHandlerToFlushCount, &phaseHandlerToFlushSum, &phaseHandlerToFlushMax, time.Duration(now-handlerDone))
	}
	if inline {
		recordPhase(&phaseInlineTotalCount, &phaseInlineTotalSum, &phaseInlineTotalMax, time.Duration(now-start))
	}
}

type partialFrame struct {
	bytes   int
	request OnRequest
	timer   atomic.Pointer[time.Timer]
}

var frameDiagnostics struct {
	lightDirect, lightTakeovers, lightOverBudget                 atomic.Uint64
	complete, deferred, resumed, expired, closing, timed, bypass atomic.Uint64
	inlineComplete, inlineFallback, inlineSkipped                atomic.Uint64
	inlineEligible, inlineWriteWait                              atomic.Uint64
	batchLightStaged, batchLightInline, batchLightWorker         atomic.Uint64
	workerStart, workerDone, inlineDone                          atomic.Uint64
	readerHandoff, readerBusy                                    atomic.Uint64
}

var appendReaderDiagnostics func(map[string]uint64)

func frameDiagnosticValues() map[string]uint64 {
	if !diagEnabled {
		return nil
	}
	values := map[string]uint64{
		"complete_at_check": frameDiagnostics.complete.Load(), "deferred": frameDiagnostics.deferred.Load(),
		"resumed_complete": frameDiagnostics.resumed.Load(), "resumed_timeout": frameDiagnostics.expired.Load(),
		"resumed_close": frameDiagnostics.closing.Load(), "deadline_bypass": frameDiagnostics.timed.Load(),
		"reader_handoff": frameDiagnostics.readerHandoff.Load(), "reader_busy": frameDiagnostics.readerBusy.Load(),
		"prefix_bypass":      frameDiagnostics.bypass.Load(),
		"frame_ready":        frameDiagnostics.complete.Load(),
		"light_direct":       frameDiagnostics.lightDirect.Load(),
		"light_takeovers":    frameDiagnostics.lightTakeovers.Load(),
		"light_over_budget":  frameDiagnostics.lightOverBudget.Load(),
		"inline_eligible":    frameDiagnostics.inlineEligible.Load(),
		"inline_complete":    frameDiagnostics.inlineComplete.Load(),
		"inline_write_wait":  frameDiagnostics.inlineWriteWait.Load(),
		"batch_light_staged": frameDiagnostics.batchLightStaged.Load(),
		"batch_light_inline": frameDiagnostics.batchLightInline.Load(),
		"batch_light_worker": frameDiagnostics.batchLightWorker.Load(),
		"inline_fallback":    frameDiagnostics.inlineFallback.Load(),
		"inline_skipped":     frameDiagnostics.inlineSkipped.Load(),
		"worker_start":       frameDiagnostics.workerStart.Load(),
		"worker_done":        frameDiagnostics.workerDone.Load(),
		"inline_done":        frameDiagnostics.inlineDone.Load(),
		"connection_workers": connWorkerDiagnostics.plans.Load(), "worker_tasks": connWorkerDiagnostics.submitted.Load(),
		"worker_limit_fallback": connWorkerDiagnostics.excess.Load(),
		"recycled_rx_tails":     recycledRXTails.Load(),
	}
	if appendReaderDiagnostics != nil {
		appendReaderDiagnostics(values)
	}
	return values
}

// The high half counts samples over budget, the low half counts all starts.
// A single add keeps the numerator and denominator in the same window.
const readerQueueBudget = 100 * time.Microsecond

func (f *frameAdmission) observeWorkerStart() {
	increment := uint64(1)
	if time.Since(f.queuedAt) >= readerQueueBudget {
		increment += 1 << 32
	}
	f.queueWaits.Add(increment)
	f.queueWaits = nil
}

func matchesTCPListener(addr net.Addr, opts *options, port int) bool {
	tcp, ok := addr.(*net.TCPAddr)
	return ok && tcp != nil && opts != nil && opts.onRequest != nil &&
		(port == useTTHeaderListener && opts.adaptiveTTHeader || port > 0 && tcp.Port == port)
}

type ttHeaderFrameInfo struct {
	need     int
	complete bool
}

// inspectTTHeaderFrame parses the admission prefix and reports whether the
// buffer holds a complete TTHeader frame. It does not consume bytes.
func (c *connection) inspectTTHeaderFrame() (ttHeaderFrameInfo, bool) {
	const prefixSize = 14
	var info ttHeaderFrameInfo
	available := c.inputBuffer.Len()
	if available < prefixSize || !c.IsActive() {
		return info, false
	}
	if frameWantCacheEnabled && c.frames != nil && c.frames.wantTotal > 0 {
		info.need = c.frames.wantTotal
		info.complete = available >= info.need
		return info, true
	}
	prefix, err := c.inputBuffer.Peek(prefixSize)
	if err != nil || binary.BigEndian.Uint16(prefix[4:]) != 0x1000 {
		return info, false
	}
	body := binary.BigEndian.Uint32(prefix)
	header := uint32(binary.BigEndian.Uint16(prefix[12:])) * 4
	if body > 64<<10 || header < 2 || body < prefixSize-4+header {
		return info, false
	}
	info.need = int(body) + 4
	info.complete = available >= info.need
	if frameWantCacheEnabled && c.frames != nil {
		c.frames.wantTotal = info.need
	}
	return info, true
}

// clearFrameWantTotal invalidates the cached frame length after onRequest has
// consumed the frame. It is called under the connection processing lock.
func (c *connection) clearFrameWantTotal() {
	if c.frames != nil {
		c.frames.wantTotal = 0
	}
}

// hasSingleCompleteFrame is the inline fast-path predicate: the complete frame
// must be the only buffered data. Coalesced or trailing bytes keep the normal
// worker path so the inline request cannot run into a partial next frame.
func (c *connection) hasSingleCompleteFrame() bool {
	info, ok := c.inspectTTHeaderFrame()
	return ok && info.complete && c.inputBuffer.Len() == info.need
}

// Called only by the holder of processing. A pending frame retains that lock
// but posts no task. The poller may append to the LinkBuffer in the meantime.
func (c *connection) deferPartialFrame(request OnRequest) bool {
	return c.deferFrameIfIncomplete(request, true)
}

func (c *connection) deferFrameIfIncomplete(request OnRequest, markReady bool) bool {
	info, ok := c.inspectTTHeaderFrame()
	if !ok {
		if diagEnabled && c.inputBuffer.Len() > 0 {
			frameDiagnostics.bypass.Add(1)
		}
		return false
	}
	if info.complete {
		if diagEnabled {
			frameDiagnostics.complete.Add(1)
		}
		if markReady {
			c.markFrameReady()
		}
		return false
	}
	// A configured timeout starts at the original codec read. Keep that
	// timing and the existing error callback for deadline-sensitive readers.
	if c.readTimeout != 0 || c.readDeadline != 0 {
		if diagEnabled {
			frameDiagnostics.timed.Add(1)
		}
		return false
	}
	// Publishing pending can immediately start another task. Finish any
	// output owned by the current batch before its processing lock moves.
	if c.batchWrites && c.batchFlush.Load() {
		c.finishBatchFlush()
	}
	wait := &partialFrame{bytes: info.need, request: request}
	c.frames.pending.Store(wait)
	if diagEnabled {
		frameDiagnostics.deferred.Add(1)
	}
	// Return a stalled or malformed partial frame to the normal decoder.
	// Even a peer that never sends the remainder cannot hold admission forever.
	timer := time.AfterFunc(2*time.Millisecond, func() {
		if c.frames.pending.CompareAndSwap(wait, nil) {
			if diagEnabled {
				frameDiagnostics.expired.Add(1)
			}
			c.startProcessing(nil, request)
		}
	})
	wait.timer.Store(timer)
	if c.frames.pending.Load() != wait {
		timer.Stop()
	}
	// The last append or close could have raced publication of pending.
	c.resumePartialFrame(c.inputBuffer.Len(), !c.IsActive())
	return true
}

func (c *connection) resumePartialFrame(available int, closing bool) bool {
	wait := c.frames.pending.Load()
	if wait == nil {
		return false
	}
	if !closing && available < wait.bytes {
		return true
	}
	if !c.frames.pending.CompareAndSwap(wait, nil) {
		return false
	}
	if timer := wait.timer.Load(); timer != nil {
		timer.Stop()
	}
	if diagEnabled {
		if closing {
			frameDiagnostics.closing.Add(1)
		} else {
			frameDiagnostics.resumed.Add(1)
		}
	}
	c.markFrameReady()
	c.startProcessing(nil, wait.request)
	return true
}
