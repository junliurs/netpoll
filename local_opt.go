// Copyright 2026 ByteDance
//
// Netpoll options and diagnostics for impression_cache.

package netpoll

import (
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

var (
	// fastWaitEnabled skips the empty epoll_wait(0) probe and runtime.Gosched
	// when the previous batch was not full, going straight back to a blocking
	// wait. A full batch still probes non-blockingly.
	fastWaitEnabled = os.Getenv("NETPOLL_FAST_WAIT") == "1"
	// diagEnabled gates the counters below; the measured path has no atomics.
	diagEnabled = os.Getenv("NETPOLL_DIAG") == "1"
	// An explicit value overrides the governed listener's inline default.
	inlineCompleteSetting = os.Getenv("NETPOLL_INLINE_COMPLETE")
	// frameWantCacheEnabled keeps the parsed frame length on the connection
	// until onRequest consumes the frame. It removes repeated prefix parsing
	// from deferPartialFrame/hasSingleCompleteFrame; invalidated after each
	// onRequest call.
	frameWantCacheEnabled = os.Getenv("NETPOLL_FRAME_WANT_CACHE") == "1"
	// phaseSampleEvery samples 1/N requests for frame-ready -> worker-start,
	// worker-start -> handler-done and handler-done -> flush-done. Zero
	// disables sampling; only sampled requests call time.Now.
	phaseSampleEvery = func() uint64 {
		n, _ := strconv.ParseUint(os.Getenv("NETPOLL_PHASE_SAMPLE_EVERY"), 10, 32)
		if n < 2 || n&(n-1) != 0 {
			return 0
		}
		return n
	}()
	phaseSampleMask = phaseSampleEvery - 1
)

// SetInlineEligible installs the light-request predicate used by
// NETPOLL_INLINE_COMPLETE. It must be called before the server accepts
// connections. A nil predicate keeps the original "inline every complete
// single frame" behavior. The predicate runs on the poller while the
// connection processing lock is held, so it must be cheap, non-blocking and
// must not call back into netpoll.
func SetInlineEligible(fn func(Connection) bool) {
	inlineEligible = fn
}

var inlineEligible func(Connection) bool

func canInline(c Connection) bool {
	return inlineEligible == nil || inlineEligible(c)
}

// NETPOLL_POLLER_NUM overrides the default poller count (GOMAXPROCS/20+1).
// It must be applied before the first connection is created, so package init
// is the only safe point.
func init() {
	if n, err := strconv.Atoi(os.Getenv("NETPOLL_POLLER_NUM")); err == nil && n > 0 {
		if err := pollmanager.SetNumLoops(n); err != nil {
			fmt.Printf("NETPOLL: set poller num %d failed: %v\n", n, err)
		}
	}
}

var (
	diagWaitCalls        atomic.Int64
	diagEmptyProbes      atomic.Int64
	diagGosched          atomic.Int64
	diagFastBlocks       atomic.Int64
	diagFastSkips        atomic.Int64
	diagWaitReadCalls    atomic.Int64
	diagWaitReadBlocks   atomic.Int64
	diagFirstStart       atomic.Int64
	diagMoreData         atomic.Int64
	diagNoTrigger        atomic.Int64
	diagSubmitWouldBlock atomic.Int64
)

var (
	phaseSeq                                                                 atomic.Uint64
	phaseReadyToStartCount, phaseReadyToStartSum, phaseReadyToStartMax       atomic.Int64
	phaseStartToHandlerCount, phaseStartToHandlerSum, phaseStartToHandlerMax atomic.Int64
	phaseHandlerToFlushCount, phaseHandlerToFlushSum, phaseHandlerToFlushMax atomic.Int64
	phaseInlineTotalCount, phaseInlineTotalSum, phaseInlineTotalMax          atomic.Int64
)

func phaseSample() bool {
	return phaseSampleEvery != 0 && phaseSeq.Add(1)&phaseSampleMask == 0
}

func recordPhase(count, sum, max *atomic.Int64, d time.Duration) {
	if d < 0 {
		return
	}
	v := d.Nanoseconds()
	count.Add(1)
	sum.Add(v)
	for old := max.Load(); v > old && !max.CompareAndSwap(old, v); old = max.Load() {
	}
}

func phaseReport() string {
	if phaseSampleEvery == 0 {
		return ""
	}
	return fmt.Sprintf(" phase: ready_to_start n=%d sum_ns=%d max_ns=%d start_to_handler n=%d sum_ns=%d max_ns=%d handler_to_flush n=%d sum_ns=%d max_ns=%d inline_total n=%d sum_ns=%d max_ns=%d",
		phaseReadyToStartCount.Load(), phaseReadyToStartSum.Load(), phaseReadyToStartMax.Load(),
		phaseStartToHandlerCount.Load(), phaseStartToHandlerSum.Load(), phaseStartToHandlerMax.Load(),
		phaseHandlerToFlushCount.Load(), phaseHandlerToFlushSum.Load(), phaseHandlerToFlushMax.Load(),
		phaseInlineTotalCount.Load(), phaseInlineTotalSum.Load(), phaseInlineTotalMax.Load())
}

func frameReport() string {
	if !diagEnabled {
		return ""
	}
	return fmt.Sprintf(" frame: ready=%d inline_eligible=%d inline_complete=%d inline_fallback=%d inline_skipped=%d worker_start=%d worker_done=%d inline_done=%d reader_handoff=%d reader_busy=%d",
		frameDiagnostics.complete.Load(), frameDiagnostics.inlineEligible.Load(),
		frameDiagnostics.inlineComplete.Load(), frameDiagnostics.inlineFallback.Load(),
		frameDiagnostics.inlineSkipped.Load(), frameDiagnostics.workerStart.Load(),
		frameDiagnostics.workerDone.Load(), frameDiagnostics.inlineDone.Load(),
		frameDiagnostics.readerHandoff.Load(), frameDiagnostics.readerBusy.Load())
}

// DiagReport returns the NETPOLL_DIAG counter snapshot, or "" when disabled.
func DiagReport() string {
	if !diagEnabled {
		return ""
	}
	return fmt.Sprintf("netpoll diag: wait=%d empty_probe=%d gosched=%d fast_block=%d fast_skip_gosched=%d wait_read=%d wait_read_block=%d first_start=%d more_data=%d no_trigger=%d submit_would_block=%d%s%s",
		diagWaitCalls.Load(), diagEmptyProbes.Load(), diagGosched.Load(),
		diagFastBlocks.Load(), diagFastSkips.Load(), diagWaitReadCalls.Load(),
		diagWaitReadBlocks.Load(), diagFirstStart.Load(), diagMoreData.Load(),
		diagNoTrigger.Load(), diagSubmitWouldBlock.Load(), frameReport(), phaseReport())
}
