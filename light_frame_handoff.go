//go:build !windows

package netpoll

import (
	"encoding/binary"

	"github.com/cloudwego/netpoll/internal/runner"
)

type lightFramePolicy struct {
	method        string
	maxFrameBytes int
}

var lightFrameHandoff *lightFramePolicy

// SetLightFrameHandoff selects a lightweight unary method before serving.
// Matched frames use single-frame serving and can hand off a blocked write.
// On Linux a timed ownership transfer protects the direct callback path.
func SetLightFrameHandoff(method string, maxFrameBytes int) {
	lightFrameHandoff = &lightFramePolicy{method: method, maxFrameBytes: maxFrameBytes}
}

func (c *connection) canServeLight() bool {
	return lightFrameHandoff != nil && lightFrameHandoff.method != "" &&
		c.frames.inlineComplete && c.batchWrites && canInline(c) && lightFrameHandoff.matches(c.inputBuffer)
}

func (b *stagedBatch) addLight(c *connection, request OnRequest) bool {
	if b.count == len(b.light) || lightFrameHandoff == nil || lightFrameHandoff.method == "" ||
		!c.hasSingleCompleteFrame() || !c.canServeLight() {
		return false
	}
	c.markFrameReady()
	c.countConnectionDispatch()
	b.light[b.count] = stagedRequest{c, request}
	b.count++
	if diagEnabled {
		frameDiagnostics.complete.Add(1)
		frameDiagnostics.batchLightStaged.Add(1)
	}
	return true
}

// Dispatch each held connection independently before transferring the poller.
// A callback can synchronously wait for another frame from the same batch.
func (b *stagedBatch) drainLight(serving bool) {
	for i := 0; i < b.count; i++ {
		job := b.light[i]
		b.light[i] = stagedRequest{}
		// A final read on HUP may have appended another frame since admission.
		light := serving && job.conn.IsActive() && job.conn.canServeLight()
		if diagEnabled {
			frameDiagnostics.batchLightWorker.Add(1)
		}
		job.conn.submitLocked(connectionWork{request: job.request, light: light})
	}
	b.count = 0
}

func (c *connection) serveLightFrame(request OnRequest) {
	ctx := c.ctx
	defer func() {
		if v := recover(); v != nil {
			// processTaskInline already closed the connection.
			runner.RunTask(ctx, func() { panic(v) })
		}
	}()
	wait, phaseStart, handlerDone := c.processTaskInline(request)
	if !wait {
		return
	}
	if diagEnabled {
		frameDiagnostics.inlineWriteWait.Add(1)
	}
	// Queueing the continuation must consume the original write timeout.
	timer, timerErr := c.startWriteTimer()
	runner.RunTask(ctx, func() {
		err := timerErr
		if err == nil {
			err = c.waitWriteDone(timer)
		}
		c.unlock(flushing)
		if phaseStart != 0 {
			finishFramePhase(phaseStart, handlerDone, true)
		}
		c.finishFlushDone(err)
		if err != nil && c.IsActive() {
			c.Close()
		}
		// The original request has run. Only unread input and close callbacks
		// remain. The normal task releases the connection's processing lock.
		c.runWorkerTask(connectionWork{request: request})
	})
}

// Inspect only the TTHeader prefix and the inner framed Thrift CALL envelope.
// Kitex dispatches on the body method. A method advertised in transport
// metadata is insufficient. If either prefix crosses a buffer boundary the
// protected path can handle it without coalescing or copying the payload.
func (p *lightFramePolicy) matches(buf *LinkBuffer) bool {
	size := buf.Len()
	if p.method == "" || size > p.maxFrameBytes {
		return false
	}
	var slots [4][]byte
	parts := buf.GetBytes(slots[:])
	if len(parts) == 0 || len(parts[0]) < 16 {
		return false
	}
	h := parts[0]
	if binary.BigEndian.Uint32(h) != uint32(size-4) || binary.BigEndian.Uint16(h[4:]) != 0x1000 ||
		binary.BigEndian.Uint16(h[6:])&^uint16(1) != 0 || h[14] != 0 || h[15] != 0 {
		return false
	}
	headerWords := int(binary.BigEndian.Uint16(h[12:]))
	offset := 14 + 4*headerWords
	payloadLen := size - offset
	// Inner length, version and type, method length, method, seqID and STOP.
	if headerWords == 0 || payloadLen < 17 || len(p.method) > payloadLen-17 {
		return false
	}
	for _, part := range parts {
		if offset >= len(part) {
			offset -= len(part)
			continue
		}
		wire := part[offset:]
		end := 12 + len(p.method)
		return len(wire) >= end+4 &&
			binary.BigEndian.Uint32(wire) == uint32(payloadLen-4) &&
			binary.BigEndian.Uint32(wire[4:]) == 0x80010001 &&
			binary.BigEndian.Uint32(wire[8:]) == uint32(len(p.method)) &&
			string(wire[12:end]) == p.method &&
			binary.BigEndian.Uint32(wire[end:]) == binary.BigEndian.Uint32(h[8:])
	}
	return false
}
