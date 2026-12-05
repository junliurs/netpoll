// Copyright 2022 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !windows

package netpoll

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cloudwego/netpoll/internal/runner"
)

// ------------------------------------ implement OnPrepare, OnRequest, CloseCallback ------------------------------------

type gracefulExit interface {
	isIdle() (yes bool)
	Close() (err error)
}

// onEvent is the collection of event processing.
// OnPrepare, OnRequest, CloseCallback share the lock processing,
// which is a CAS lock and can only be cleared by OnRequest.
type onEvent struct {
	ctx                  context.Context
	onConnectCallback    atomic.Value
	onDisconnectCallback atomic.Value
	onRequestCallback    atomic.Value
	closeCallbacks       atomic.Value // value is latest *callbackNode
}

type callbackNode struct {
	fn  CloseCallback
	pre *callbackNode
}

// SetOnConnect set the OnConnect callback.
func (c *connection) SetOnConnect(onConnect OnConnect) error {
	if onConnect != nil {
		c.onConnectCallback.Store(onConnect)
	}
	return nil
}

// SetOnDisconnect set the OnDisconnect callback.
func (c *connection) SetOnDisconnect(onDisconnect OnDisconnect) error {
	if onDisconnect != nil {
		c.onDisconnectCallback.Store(onDisconnect)
	}
	return nil
}

// SetOnRequest initialize ctx when setting OnRequest.
func (c *connection) SetOnRequest(onRequest OnRequest) error {
	if onRequest == nil {
		return nil
	}
	c.onRequestCallback.Store(onRequest)
	// fix: trigger OnRequest if there is already input data.
	if !c.inputBuffer.IsEmpty() {
		c.onRequest()
	}
	return nil
}

// AddCloseCallback adds a CloseCallback to this connection.
func (c *connection) AddCloseCallback(callback CloseCallback) error {
	if callback == nil {
		return nil
	}
	cb := &callbackNode{}
	cb.fn = callback
	if pre := c.closeCallbacks.Load(); pre != nil {
		cb.pre = pre.(*callbackNode)
	}
	c.closeCallbacks.Store(cb)
	return nil
}

// onPrepare supports close connection, but not read/write data.
// connection will be registered by this call after preparing.
func (c *connection) onPrepare(opts *options) (err error) {
	if opts != nil {
		c.SetOnConnect(opts.onConnect)
		c.SetOnDisconnect(opts.onDisconnect)
		c.SetOnRequest(opts.onRequest)
		c.SetReadTimeout(opts.readTimeout)
		c.SetWriteTimeout(opts.writeTimeout)
		c.SetIdleTimeout(opts.idleTimeout)

		// calling prepare first and then register.
		if opts.onPrepare != nil {
			c.ctx = opts.onPrepare(c)
		}
	}

	if c.ctx == nil {
		c.ctx = context.Background()
	}
	// prepare may close the connection.
	if c.IsActive() {
		return c.register()
	}
	return nil
}

// onConnect is responsible for executing onRequest if there is new data coming after onConnect callback finished.
func (c *connection) onConnect() {
	onConnect, _ := c.onConnectCallback.Load().(OnConnect)
	if onConnect == nil {
		c.changeState(connStateNone, connStateConnected)
		return
	}
	if !c.lock(connecting) {
		// it never happens because onDisconnect will not lock connecting if c.connected == 0
		return
	}
	onRequest, _ := c.onRequestCallback.Load().(OnRequest)
	c.onProcess(onConnect, onRequest)
}

// when onDisconnect called, c.IsActive() must return false
func (c *connection) onDisconnect() {
	onDisconnect, _ := c.onDisconnectCallback.Load().(OnDisconnect)
	if onDisconnect == nil {
		return
	}
	onConnect, _ := c.onConnectCallback.Load().(OnConnect)
	if onConnect == nil {
		// no need lock if onConnect is nil
		// it's ok to force set state to disconnected since onConnect is nil
		c.setState(connStateDisconnected)
		onDisconnect(c.ctx, c)
		return
	}
	// check if OnConnect finished when onConnect != nil && onDisconnect != nil
	if c.getState() != connStateNone && c.lock(connecting) { // means OnConnect already finished
		// protect onDisconnect run once
		// if CAS return false, means OnConnect already helps to run onDisconnect
		if c.changeState(connStateConnected, connStateDisconnected) {
			onDisconnect(c.ctx, c)
		}
		c.unlock(connecting)
		return
	}
	// OnConnect is not finished yet, return and let onConnect helps to call onDisconnect
}

// onRequest is responsible for executing the closeCallbacks after the connection has been closed.
func (c *connection) onRequest() bool {
	return c.onRequestWithStage(nil)
}

func (c *connection) onRequestWithStage(stage *stagedBatch) (needTrigger bool) {
	onRequest, ok := c.onRequestCallback.Load().(OnRequest)
	if !ok {
		return true
	}
	// wait onConnect finished first
	if c.getState() == connStateNone && c.onConnectCallback.Load() != nil {
		// let onConnect to call onRequest
		return
	}
	processed := c.onProcessWithStage(nil, onRequest, stage)
	// if not processed, should trigger read
	return !processed
}

// onProcess is responsible for executing the onConnect/onRequest function serially,
// and make sure the connection has been closed correctly if user call c.Close() in onConnect/onRequest function.
func (c *connection) onProcess(onConnect OnConnect, onRequest OnRequest) bool {
	return c.onProcessWithStage(onConnect, onRequest, nil)
}

func (c *connection) onProcessWithStage(onConnect OnConnect, onRequest OnRequest, stage *stagedBatch) (processed bool) {
	// task already exists
	if !c.lock(processing) {
		return false
	}
	if stage != nil && stage.conn == nil && onRequest != nil && c.hasSingleCompleteFrame() {
		c.markFrameReady()
		if lightFrameHandoff != nil || canInline(c) {
			if diagEnabled {
				frameDiagnostics.complete.Add(1)
				if lightFrameHandoff == nil {
					frameDiagnostics.inlineEligible.Add(1)
				}
			}
			c.countConnectionDispatch()
			stage.stagedRequest = stagedRequest{c, onRequest}
			return true
		}
		if diagEnabled {
			frameDiagnostics.inlineSkipped.Add(1)
		}
	}
	if stage != nil && stage.conn != nil && onRequest != nil && stage.addLight(c, onRequest) {
		return true
	}
	if onConnect == nil && onRequest != nil && c.frames != nil && c.deferPartialFrame(onRequest) {
		return true
	}
	c.startProcessing(onConnect, onRequest)
	return true
}

// The caller owns processing until the task completes or transfers it to a
// pending frame. The same task handles EOF, callbacks and orderly shutdown.
func (c *connection) startProcessing(onConnect OnConnect, onRequest OnRequest) {
	if c.dispatchesToWorker != 0 && onConnect == nil && onRequest != nil && c.Len() > 0 && c.IsActive() {
		c.countConnectionDispatch()
	}
	if c.frames != nil && c.frames.inlineComplete && onConnect == nil && onRequest != nil && !c.frames.stageOnPoller && lightFrameHandoff == nil {
		if c.hasSingleCompleteFrame() {
			c.markFrameReady()
			if canInline(c) {
				c.submitLocked(connectionWork{request: onRequest, light: true})
				return
			}
			if diagEnabled {
				frameDiagnostics.inlineSkipped.Add(1)
			}
		} else if diagEnabled {
			frameDiagnostics.inlineFallback.Add(1)
		}
	}
	c.submitLocked(connectionWork{connect: onConnect, request: onRequest})
}

// submitLocked hands the task to the normal worker/runner while the caller
// still owns the processing lock. The callee continues with that ownership.
func (c *connection) submitLocked(work connectionWork) {
	if c.worker != nil {
		c.worker.submit(c, work)
		return
	}
	runner.RunTask(c.ctx, func() { c.processTask(work) })
}

// processTaskInline runs one admitted frame on the current executor. The epoll
// reader remains available while user code or its synchronous callees block.
func (c *connection) processTaskInline(onRequest OnRequest) (waitingForWrite bool, phaseStart, handlerDone int64) {
	panicked := true
	flushDone := false
	if diagEnabled {
		defer frameDiagnostics.inlineDone.Add(1)
	}
	defer func() {
		if !panicked {
			return
		}
		c.unlock(processing)
		if c.IsActive() {
			c.Close()
		} else {
			c.closeCallback(false, false)
		}
	}()
	if phaseSampleEvery != 0 {
		phaseStart = c.takeFramePhase()
		if phaseStart != 0 {
			defer func() {
				if !waitingForWrite {
					finishFramePhase(phaseStart, handlerDone, true)
				}
			}()
		}
	}
	if c.batchWrites {
		c.batchFlush.Store(true)
		// On a callback panic the normal request epilogue cannot run.
		defer func() {
			if !flushDone {
				c.finishBatchFlush()
			}
		}()
	}
	if onRequest != nil && c.Reader().Len() > 0 {
		_ = onRequest(c.ctx, c)
		c.clearFrameWantTotal()
		if phaseStart != 0 {
			handlerDone = time.Now().UnixNano()
		}
	}
	if c.batchWrites {
		flushDone = true
		if c.flushBatch(true) {
			// The worker takes both locks and completes the write.
			panicked = false
			return true, phaseStart, handlerDone
		}
	}
	closedBy := c.status(closing)
	if closedBy != none {
		needDetach := closedBy == user
		c.closeCallback(false, needDetach)
		panicked = false
		return
	}
	if c.Reader().Len() > 0 {
		c.submitLocked(connectionWork{request: onRequest})
		panicked = false
		return
	}
	c.unlock(processing)
	// Same close/race checks as processTask. If data arrived after the unlock,
	// hand it to the worker rather than looping inline.
	if c.status(closing) != 0 && c.lock(processing) {
		c.closeCallback(false, false)
		panicked = false
		return
	}
	if onRequest != nil && c.Reader().Len() > 0 && c.lock(processing) {
		c.submitLocked(connectionWork{request: onRequest})
		panicked = false
		return
	}
	panicked = false
	return
}

func (c *connection) processTask(work connectionWork) {
	if f := c.frames; f != nil && f.queueWaits != nil {
		f.observeWorkerStart()
	}
	if work.light {
		if diagEnabled {
			frameDiagnostics.inlineEligible.Add(1)
			frameDiagnostics.inlineComplete.Add(1)
		}
		c.serveLightFrame(work.request)
		return
	}
	onConnect, onRequest := work.connect, work.request
	panicked := true
	defer func() {
		if !panicked {
			return
		}
		// cannot use recover() here, since we don't want to break the panic stack
		c.unlock(processing)
		if c.IsActive() {
			c.Close()
		} else {
			c.closeCallback(false, false)
		}
	}()
	// trigger onConnect first
	if onConnect != nil && c.changeState(connStateNone, connStateConnected) {
		c.ctx = onConnect(c.ctx, c)
		if !c.IsActive() && c.changeState(connStateConnected, connStateDisconnected) {
			// since we hold connecting lock, so we should help to call onDisconnect here
			onDisconnect, _ := c.onDisconnectCallback.Load().(OnDisconnect)
			if onDisconnect != nil {
				onDisconnect(c.ctx, c)
			}
		}
		c.unlock(connecting)
	}
	for {
		if c.processRequestBatch(onRequest) {
			panicked = false
			return
		}
		if closedBy := c.status(closing); closedBy != none {
			c.closeCallback(false, closedBy == user)
			panicked = false
			return
		}
		c.unlock(processing)
		// A concurrent close or new input could have missed the lock.
		if c.status(closing) != 0 && c.lock(processing) {
			c.closeCallback(false, false)
			panicked = false
			return
		}
		if onRequest == nil || c.Reader().Len() == 0 || !c.lock(processing) {
			panicked = false
			return
		}
		if c.frames != nil && c.deferPartialFrame(onRequest) {
			panicked = false
			return
		}
	}
}

// Return with the response flushed while the caller still owns processing.
// A deferred partial frame transfers processing to its receiver or timer.
func (c *connection) processRequestBatch(onRequest OnRequest) (transferred bool) {
	var phaseStart, handlerDone int64
	if phaseSampleEvery != 0 {
		phaseStart = c.takeFramePhase()
		if phaseStart != 0 {
			defer func() { finishFramePhase(phaseStart, handlerDone, false) }()
		}
	}
	if c.batchWrites {
		c.batchFlush.Store(true)
		defer func() {
			if !transferred {
				c.finishBatchFlush()
			}
		}()
	}
	if onRequest == nil || c.Reader().Len() == 0 {
		return false
	}
	for {
		// Process any readable input once, including the send-and-close case.
		_ = onRequest(c.ctx, c)
		c.clearFrameWantTotal()
		if phaseStart != 0 {
			handlerDone = time.Now().UnixNano()
		}
		// A deferred completion can still be using the connection's request
		// state. Finish the batch before dispatching another callback on it.
		if c.status(closing) == user || c.Reader().Len() == 0 ||
			c.flushPending.Load() == pendingFlushWithCallbacks {
			return false
		}
		if c.frames != nil && c.deferFrameIfIncomplete(onRequest, false) {
			return true
		}
	}
}

// closeCallback .
// It can be confirmed that closeCallback and onRequest will not be executed concurrently.
// If onRequest is still running, it will trigger closeCallback on exit.
func (c *connection) closeCallback(needLock, needDetach bool) (err error) {
	if needLock && !c.lock(processing) {
		return nil
	}
	if c.flushPending.Load() == pendingFlushWithCallbacks {
		c.stop(flushing)
		c.flushPending.Store(noPendingFlush)
		done := c.flushDone
		c.flushDone = nil
		runFlushCompletions(done, 0, Exception(ErrConnClosed, "when closing a deferred write"))
	}
	if needDetach && c.operator.poll != nil { // If Close is called during OnPrepare, poll is not registered.
		// PollDetach only happen when user call conn.Close() or poller detect error
		if err := c.operator.Control(PollDetach); err != nil {
			logger.Printf("NETPOLL: closeCallback[%v,%v] detach operator failed: %v", needLock, needDetach, err)
		}
	}
	latest := c.closeCallbacks.Load()
	if latest == nil {
		return nil
	}
	for callback := latest.(*callbackNode); callback != nil; callback = callback.pre {
		callback.fn(c)
	}
	return nil
}

// register only use for connection register into poll.
func (c *connection) register() (err error) {
	err = c.operator.Control(PollReadable)
	if err != nil {
		logger.Printf("NETPOLL: connection register failed: %v", err)
		c.Close()
		return Exception(ErrConnClosed, err.Error())
	}
	return nil
}

// isIdle implements gracefulExit.
func (c *connection) isIdle() (yes bool) {
	return c.isUnlock(processing) &&
		c.inputBuffer.IsEmpty() &&
		c.outputBuffer.IsEmpty()
}
