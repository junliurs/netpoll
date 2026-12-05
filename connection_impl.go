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
	"io"
	"net"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type connState = int32

const (
	connStateNone         = 0
	connStateConnected    = 1
	connStateDisconnected = 2
)

const (
	noPendingFlush uint32 = iota
	pendingFlush
	pendingFlushWithCallbacks
)

type flushCompletion struct {
	end  int
	done func(error)
}

// connection is the implementation of Connection
type connection struct {
	netFD
	onEvent
	locker
	operator      *FDOperator
	readTimeout   time.Duration
	readDeadline  int64 // UnixNano(). it overwrites readTimeout. 0 if not set.
	readTimer     *time.Timer
	readTrigger   chan error
	waitReadSize  int64
	writeTimeout  time.Duration
	writeDeadline int64 // UnixNano(). it overwrites writeTimeout. 0 if not set.
	writeTimer    *time.Timer
	writeTrigger  chan error
	inputBuffer   *LinkBuffer
	frames        *frameAdmission
	worker        *connectionWorker
	outputBuffer  *LinkBuffer
	outputBarrier *barrier
	maxSize       int       // The maximum size of data between two Release().
	bookSize      int       // The size of data that can be read at once.
	state         connState // Connection state should be changed sequentially.

	dispatchesToWorker uint8 // Remaining data dispatches before reserving a worker, under processing ownership.
	recycleRXTail      bool
	batchWrites        bool

	batchFlush   atomic.Bool // The processing goroutine defers response flushes to the end of its event batch.
	flushPending atomic.Uint32
	flushDone    []flushCompletion // Protected by the flushing lock.
	flushBytes   int               // Buffered bytes at the start of a tracked send.
}

var batchFlushSetting = os.Getenv("NETPOLL_BATCH_FLUSH")
var recycleRXPort, _ = strconv.Atoi(os.Getenv("NETPOLL_RX_RECYCLE_PORT"))
var recycledRXTails atomic.Uint64

var (
	_ Connection = &connection{}
	_ Reader     = &connection{}
	_ Writer     = &connection{}
)

// Reader implements Connection.
func (c *connection) Reader() Reader {
	return c
}

// Writer implements Connection.
func (c *connection) Writer() Writer {
	return c
}

// IsActive implements Connection.
func (c *connection) IsActive() bool {
	return c.isCloseBy(none)
}

// SetIdleTimeout implements Connection.
func (c *connection) SetIdleTimeout(timeout time.Duration) error {
	if timeout > 0 {
		return c.SetKeepAlive(int(timeout.Seconds()))
	}
	return nil
}

// SetReadTimeout implements Connection.
func (c *connection) SetReadTimeout(timeout time.Duration) error {
	if timeout >= 0 {
		c.readTimeout = timeout
	}
	c.readDeadline = 0
	return nil
}

// SetWriteTimeout implements Connection.
func (c *connection) SetWriteTimeout(timeout time.Duration) error {
	if timeout >= 0 {
		c.writeTimeout = timeout
	}
	c.writeDeadline = 0
	return nil
}

// SetDeadline implements net.Conn.SetDeadline
func (c *connection) SetDeadline(t time.Time) error {
	v := int64(0)
	if !t.IsZero() {
		v = t.UnixNano()
	}
	c.readDeadline = v
	c.writeDeadline = v
	return nil
}

// SetReadDeadline implements net.Conn.SetReadDeadline
func (c *connection) SetReadDeadline(t time.Time) error {
	if t.IsZero() {
		c.readDeadline = 0
	} else {
		c.readDeadline = t.UnixNano()
	}
	return nil
}

// SetWriteDeadline implements net.Conn.SetWriteDeadline
func (c *connection) SetWriteDeadline(t time.Time) error {
	if t.IsZero() {
		c.writeDeadline = 0
	} else {
		c.writeDeadline = t.UnixNano()
	}
	return nil
}

// ------------------------------------------ implement zero-copy reader ------------------------------------------

// Next implements Connection.
func (c *connection) Next(n int) (p []byte, err error) {
	if err = c.waitRead(n); err != nil {
		return p, err
	}
	return c.inputBuffer.Next(n)
}

// Peek implements Connection.
func (c *connection) Peek(n int) (buf []byte, err error) {
	if err = c.waitRead(n); err != nil {
		return buf, err
	}
	return c.inputBuffer.Peek(n)
}

// Skip implements Connection.
func (c *connection) Skip(n int) (err error) {
	if err = c.waitRead(n); err != nil {
		return err
	}
	return c.inputBuffer.Skip(n)
}

// Release implements Connection.
func (c *connection) Release() (err error) {
	// Check inputBuffer length first to reduce contention in mux situation.
	// c.operator.do competes with c.inputs/c.inputAck
	if c.inputBuffer.Len() == 0 && c.operator.do() {
		maxSize := c.inputBuffer.calcMaxSize()
		// Set the maximum value of maxsize equal to mallocMax to prevent GC pressure.
		if maxSize > mallocMax {
			maxSize = mallocMax
		}

		if maxSize > c.maxSize {
			c.maxSize = maxSize
		}
		// Double check length to reset tail node
		if c.inputBuffer.Len() == 0 {
			if c.recycleRXTail && c.inputBuffer.recycleEmptyTail() {
				if diagEnabled {
					recycledRXTails.Add(1)
				}
			} else {
				c.inputBuffer.resetTail(c.maxSize)
			}
		}
		c.operator.done()
	}
	return c.inputBuffer.Release()
}

// Slice implements Connection.
func (c *connection) Slice(n int) (r Reader, err error) {
	if err = c.waitRead(n); err != nil {
		return nil, err
	}
	return c.inputBuffer.Slice(n)
}

// Len implements Connection.
func (c *connection) Len() (length int) {
	return c.inputBuffer.Len()
}

// Until implements Connection.
func (c *connection) Until(delim byte) (line []byte, err error) {
	var n, l int
	for {
		if err = c.waitRead(n + 1); err != nil {
			// return all the data in the buffer
			line, _ = c.inputBuffer.Next(c.inputBuffer.Len())
			return
		}

		l = c.inputBuffer.Len()
		i := c.inputBuffer.indexByte(delim, n)
		if i < 0 {
			n = l // skip all exists bytes
			continue
		}
		return c.Next(i + 1)
	}
}

// ReadString implements Connection.
func (c *connection) ReadString(n int) (s string, err error) {
	if err = c.waitRead(n); err != nil {
		return s, err
	}
	return c.inputBuffer.ReadString(n)
}

// ReadBinary implements Connection.
func (c *connection) ReadBinary(n int) (p []byte, err error) {
	if err = c.waitRead(n); err != nil {
		return p, err
	}
	return c.inputBuffer.ReadBinary(n)
}

// ReadByte implements Connection.
func (c *connection) ReadByte() (b byte, err error) {
	if err = c.waitRead(1); err != nil {
		return b, err
	}
	return c.inputBuffer.ReadByte()
}

// ------------------------------------------ implement zero-copy writer ------------------------------------------

// Malloc implements Connection.
func (c *connection) Malloc(n int) (buf []byte, err error) {
	if !c.IsActive() {
		return nil, Exception(ErrConnClosed, "when malloc")
	}
	return c.outputBuffer.Malloc(n)
}

// MallocLen implements Connection.
func (c *connection) MallocLen() (length int) {
	return c.outputBuffer.MallocLen()
}

// Flush will send all malloc data to the peer,
// so must confirm that the allocated bytes have been correctly assigned.
//
// Flush first checks whether the out buffer is empty.
// If empty, it will call syscall.Write to send data directly,
// otherwise the buffer will be sent asynchronously by the epoll trigger.
func (c *connection) Flush() error {
	if !c.IsActive() {
		return Exception(ErrConnClosed, "when flush")
	}

	if !c.lock(flushing) {
		return Exception(ErrConcurrentAccess, "when flush")
	}
	defer c.unlock(flushing)

	if c.batchFlush.Load() {
		c.outputBuffer.Flush()
		if len(c.flushDone) == 0 {
			c.flushPending.Store(pendingFlush)
		}
		return nil
	}
	return c.flushSyncLocked()
}

// FlushSync sends all buffered data and waits for the write result, bypassing
// the batch flush when no completion is queued for OnRequest's epilogue.
func (c *connection) FlushSync() error {
	if !c.IsActive() {
		return Exception(ErrConnClosed, "when flush sync")
	}

	if !c.lock(flushing) {
		return Exception(ErrConcurrentAccess, "when flush sync")
	}
	defer c.unlock(flushing)
	return c.flushSyncLocked()
}

func (c *connection) flushSyncLocked() error {
	if len(c.flushDone) != 0 {
		return Exception(ErrConcurrentAccess, "when a deferred flush is pending")
	}
	c.outputBuffer.Flush()
	c.flushPending.Store(noPendingFlush)
	return c.flush()
}

// FlushDeferred flushes buffered output and reports the real write result
// through done when batching. The completion runs after the current OnRequest
// returns and before the next one starts. Otherwise the write happens now and
// the result is returned directly. A nil callback uses a synchronous flush.
func (c *connection) FlushDeferred(done func(error)) (deferred bool, err error) {
	if !c.IsActive() {
		return false, Exception(ErrConnClosed, "when flush")
	}

	if !c.lock(flushing) {
		return false, Exception(ErrConcurrentAccess, "when flush")
	}
	defer c.unlock(flushing)

	if !c.batchFlush.Load() || done == nil {
		return false, c.flushSyncLocked()
	}
	c.outputBuffer.Flush()
	c.flushDone = append(c.flushDone, flushCompletion{end: c.outputBuffer.Len(), done: done})
	c.flushPending.Store(pendingFlushWithCallbacks)
	return true, nil
}

// finishBatchWrite takes ownership of the completions before releasing the
// flush lock. The processing owner can then run them without the write lock.
func (c *connection) finishBatchWrite(err error) {
	done := c.flushDone
	written := 0
	if len(done) != 0 {
		if err != nil {
			// A poller write may still be acknowledging bytes after a timeout.
			// Quiesce its operator before reading the final progress.
			_ = c.operator.Control(PollDetach)
			c.operator.unused()
		}
		written = c.flushBytes - c.outputBuffer.Len()
	}
	c.flushDone = nil
	c.unlock(flushing)
	if err != nil && c.IsActive() {
		c.Close()
	}
	if !runFlushCompletions(done, written, err) && c.IsActive() {
		c.Close()
	}
}

func runFlushCompletions(done []flushCompletion, written int, err error) (completed bool) {
	completed = true
	for _, flush := range done {
		flushErr := err
		if flush.end <= written {
			flushErr = nil
		}
		if !runFlushCompletion(flush.done, flushErr) {
			completed = false
		}
	}
	return completed
}

func runFlushCompletion(done func(error), err error) (completed bool) {
	defer func() {
		if !completed {
			logger.Printf("NETPOLL: deferred write callback panicked: %v\n%s", recover(), debug.Stack())
		}
	}()
	done(err)
	return true
}

// finishBatchFlush sends the responses accumulated by one processing batch with
// a single sendmsg. The caller still holds the processing lock.
func (c *connection) finishBatchFlush() {
	c.flushBatch(false)
}

// When handOffWrite is set, a short send leaves flushing locked for the
// worker which waits for EPOLLOUT. Only one request can own the pending write.
func (c *connection) flushBatch(handOffWrite bool) bool {
	c.batchFlush.Store(false)
	pending := c.flushPending.Load()
	if pending == noPendingFlush {
		return false
	}
	if !c.lock(flushing) {
		if pending == pendingFlushWithCallbacks {
			// A second writer interrupted the batch. Close wakes that writer
			// and the processing owner's close callback drains the completions.
			c.onClose()
		}
		return false
	}
	c.flushPending.Store(noPendingFlush)
	if len(c.flushDone) != 0 {
		c.flushBytes = c.outputBuffer.Len()
	}
	wait, err := c.flushReady()
	if wait {
		if handOffWrite {
			return true
		}
		err = c.waitFlush()
	}
	c.finishBatchWrite(err)
	return false
}

// MallocAck implements Connection.
func (c *connection) MallocAck(n int) (err error) {
	if !c.IsActive() {
		return Exception(ErrConnClosed, "when malloc ack")
	}
	return c.outputBuffer.MallocAck(n)
}

// Append implements Connection.
func (c *connection) Append(w Writer) (err error) {
	if !c.IsActive() {
		return Exception(ErrConnClosed, "when append")
	}
	return c.outputBuffer.Append(w)
}

// WriteString implements Connection.
func (c *connection) WriteString(s string) (n int, err error) {
	if !c.IsActive() {
		return 0, Exception(ErrConnClosed, "when write string")
	}
	return c.outputBuffer.WriteString(s)
}

// WriteBinary implements Connection.
func (c *connection) WriteBinary(b []byte) (n int, err error) {
	if !c.IsActive() {
		return 0, Exception(ErrConnClosed, "when write binary")
	}
	return c.outputBuffer.WriteBinary(b)
}

// WriteDirect implements Connection.
func (c *connection) WriteDirect(p []byte, remainCap int) (err error) {
	if !c.IsActive() {
		return Exception(ErrConnClosed, "when write direct")
	}
	return c.outputBuffer.WriteDirect(p, remainCap)
}

// WriteByte implements Connection.
func (c *connection) WriteByte(b byte) (err error) {
	if !c.IsActive() {
		return Exception(ErrConnClosed, "when write byte")
	}
	return c.outputBuffer.WriteByte(b)
}

// ------------------------------------------ implement net.Conn ------------------------------------------

// ReadFullInto copies directly out of the LinkBuffer and shares Next's
// admission rule. A short, closed or timed-out read does not advance input.
func (c *connection) ReadFullInto(dst []byte) error {
	if err := c.waitRead(len(dst)); err != nil {
		return err
	}
	if c.inputBuffer.readCopy(dst) != len(dst) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// Read behavior is the same as net.Conn, it will return io.EOF if buffer is empty.
func (c *connection) Read(p []byte) (n int, err error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err = c.waitRead(1); err != nil {
		return 0, err
	}
	return c.inputBuffer.readCopy(p), nil
}

// Write will Flush soon.
func (c *connection) Write(p []byte) (n int, err error) {
	if !c.IsActive() {
		return 0, Exception(ErrConnClosed, "when write")
	}

	if !c.lock(flushing) {
		return 0, Exception(ErrConcurrentAccess, "when write")
	}
	defer c.unlock(flushing)
	if len(c.flushDone) != 0 {
		return 0, Exception(ErrConcurrentAccess, "when a deferred flush is pending")
	}

	dst, _ := c.outputBuffer.Malloc(len(p))
	n = copy(dst, p)
	err = c.flushSyncLocked()
	return n, err
}

// Close implements Connection.
func (c *connection) Close() error {
	// A batch with completions belongs to the request epilogue. Plain batch
	// writes can still use the existing flush-on-close behavior.
	if c.flushPending.Load() == pendingFlush && c.lock(flushing) {
		if c.flushPending.Load() == pendingFlush {
			c.flushPending.Store(noPendingFlush)
			_ = c.flush()
		}
		c.unlock(flushing)
	}
	return c.onClose()
}

// Detach detaches the connection from poller but doesn't close it.
func (c *connection) Detach() error {
	c.detaching = true
	return c.onClose()
}

// ------------------------------------------ private ------------------------------------------

var barrierPool = sync.Pool{
	New: func() interface{} {
		return &barrier{
			bs:  make([][]byte, barriercap),
			ivs: make([]syscall.Iovec, barriercap),
		}
	},
}

// init initializes the connection with options
func (c *connection) init(conn Conn, opts *options) (err error) {
	// init buffer, barrier, finalizer
	c.readTrigger = make(chan error, 1)
	c.writeTrigger = make(chan error, 1)
	c.bookSize, c.maxSize = defaultLinkBufferSize, defaultLinkBufferSize
	c.inputBuffer, c.outputBuffer = NewLinkBuffer(defaultLinkBufferSize), NewLinkBuffer()
	c.outputBarrier = barrierPool.Get().(*barrier)
	c.state = connStateNone

	c.initNetFD(conn) // conn must be *netFD{}
	if recycleRXPort > 0 && opts != nil && opts.onRequest != nil {
		addr, ok := c.localAddr.(*net.TCPAddr)
		c.recycleRXTail = ok && addr != nil && addr.Port == recycleRXPort
	}
	admitted := matchesTCPListener(c.localAddr, opts, ttHeaderFramePort)
	adaptive := admitted && opts.adaptiveTTHeader
	c.batchWrites = batchFlushSetting == "1" || adaptive && batchFlushSetting == ""
	if admitted {
		c.frames = &frameAdmission{inlineComplete: inlineCompleteSetting == "1" ||
			adaptive && inlineCompleteSetting == "" && (lightFrameHandoff != nil || inlineEligible != nil)}
	}
	if matchesTCPListener(c.localAddr, opts, connectionWorkerPort) {
		c.prepareConnectionWorker(opts)
	}
	var observed *socketIOEntry
	if socketIOTrace != nil {
		observed = socketIOTrace.register(c.fd, c.localAddr)
	}
	c.initFDOperator()
	c.initFinalizer()

	if !c.acceptedNonblock {
		syscall.SetNonblock(c.fd, true)
	}
	// enable TCP_NODELAY by default
	switch c.network {
	case "tcp", "tcp4", "tcp6":
		setTCPNoDelay(c.fd, true)
	}

	// connection initialized and prepare options
	err = c.onPrepare(opts)
	if err != nil && observed != nil {
		socketIOTrace.live.CompareAndDelete(observed.fd, observed)
	}
	return err
}

func (c *connection) initNetFD(conn Conn) {
	if nfd, ok := conn.(*netFD); ok {
		c.netFD = *nfd
		return
	}
	c.netFD = netFD{
		fd:         conn.Fd(),
		localAddr:  conn.LocalAddr(),
		remoteAddr: conn.RemoteAddr(),
	}
}

func (c *connection) initFDOperator() {
	poll := pollmanager.Pick()
	op := poll.Alloc()
	op.FD = c.fd
	op.OnRead, op.OnWrite, op.OnHup = nil, nil, c.onHup
	op.Inputs, op.InputAck = c.inputs, c.inputAck
	if c.frames != nil {
		if p, ok := poll.(interface {
			enableReaderHandoff(*FDOperator, *connection)
		}); ok {
			p.enableReaderHandoff(op, c)
		}
	}
	op.Outputs, op.OutputAck = c.outputs, c.outputAck
	c.operator = op
}

func (c *connection) initFinalizer() {
	c.AddCloseCallback(func(connection Connection) (err error) {
		c.stop(flushing)
		if c.worker != nil {
			close(c.worker.jobs)
			liveConnectionWorkers.Add(-1)
		}
		c.operator.Free()
		if socketIOTrace != nil {
			socketIOTrace.live.Delete(c.fd)
		}
		if err = c.netFD.Close(); err != nil {
			logger.Printf("NETPOLL: netFD close failed: %v", err)
		}
		c.closeBuffer()
		return nil
	})
}

func (c *connection) triggerRead(err error) {
	select {
	case c.readTrigger <- err:
	default:
	}
}

func (c *connection) triggerWrite(err error) {
	select {
	case c.writeTrigger <- err:
	default:
	}
}

// waitRead will wait full n bytes.
func (c *connection) waitRead(n int) (err error) {
	if diagEnabled {
		diagWaitReadCalls.Add(1)
	}
	if n <= c.inputBuffer.Len() {
		return nil
	}
	if diagEnabled {
		diagWaitReadBlocks.Add(1)
	}
	atomic.StoreInt64(&c.waitReadSize, int64(n))
	defer atomic.StoreInt64(&c.waitReadSize, 0)
	if dl := c.readDeadline; dl > 0 {
		timeout := time.Duration(dl - time.Now().UnixNano())
		if timeout <= 0 {
			return Exception(ErrReadTimeout, c.remoteAddr.String())
		}
		return c.waitReadWithTimeout(n, timeout)
	} else if c.readTimeout > 0 {
		return c.waitReadWithTimeout(n, c.readTimeout)
	}
	// wait full n
	for c.inputBuffer.Len() < n {
		switch c.status(closing) {
		case poller:
			return Exception(ErrEOF, "wait read")
		case user:
			return Exception(ErrConnClosed, "wait read")
		default:
			err = <-c.readTrigger
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// waitReadWithTimeout will wait full n bytes or until timeout.
func (c *connection) waitReadWithTimeout(n int, timeout time.Duration) (err error) {
	if c.readTimer == nil {
		c.readTimer = time.NewTimer(timeout)
	} else {
		c.readTimer.Reset(timeout)
	}

	for c.inputBuffer.Len() < n {
		switch c.status(closing) {
		case poller:
			// cannot return directly, stop timer first!
			err = Exception(ErrEOF, "wait read")
			goto RET
		case user:
			// cannot return directly, stop timer first!
			err = Exception(ErrConnClosed, "wait read")
			goto RET
		default:
			select {
			case <-c.readTimer.C:
				// double check if there is enough data to be read
				if c.inputBuffer.Len() >= n {
					return nil
				}
				return Exception(ErrReadTimeout, c.remoteAddr.String())
			case err = <-c.readTrigger:
				if err != nil {
					goto RET
				}
				continue
			}
		}
	}
RET:
	// clean timer.C
	if !c.readTimer.Stop() {
		<-c.readTimer.C
	}
	return err
}

// flush writes data directly.
func (c *connection) flush() error {
	wait, err := c.flushReady()
	if wait {
		return c.waitFlush()
	}
	return err
}

// flushReady attempts a nonblocking send and registers any remaining bytes
// for EPOLLOUT. The caller keeps flushing locked until waitFlush completes.
func (c *connection) flushReady() (bool, error) {
	if c.outputBuffer.IsEmpty() {
		return false, nil
	}
	bs := c.outputBuffer.GetBytes(c.outputBarrier.bs)
	if socketIOTrace != nil {
		socketIOTrace.recordFlush(c.fd, c.inputBuffer)
	}
	n, err := sendmsg(c.fd, bs, c.outputBarrier.ivs, false)
	if err != nil && err != syscall.EAGAIN {
		return false, Exception(err, "when flush")
	}
	if n > 0 {
		err = c.outputBuffer.Skip(n)
		c.outputBuffer.Release()
		if err != nil {
			return false, Exception(err, "when flush")
		}
	}
	// return if write all buffer.
	if c.outputBuffer.IsEmpty() {
		return false, nil
	}
	err = c.operator.Control(PollR2RW)
	if err != nil {
		return false, Exception(err, "when flush")
	}
	return true, nil
}

func (c *connection) waitFlush() (err error) {
	timer, err := c.startWriteTimer()
	if err != nil {
		return err
	}
	return c.waitWriteDone(timer)
}

func (c *connection) startWriteTimer() (<-chan time.Time, error) {
	timeout := c.writeTimeout
	if dl := c.writeDeadline; dl > 0 {
		timeout = time.Duration(dl - time.Now().UnixNano())
		if timeout <= 0 {
			return nil, Exception(ErrWriteTimeout, c.remoteAddr.String())
		}
	}
	if timeout == 0 {
		return nil, nil
	}

	// set write timeout
	if c.writeTimer == nil {
		c.writeTimer = time.NewTimer(timeout)
	} else {
		c.writeTimer.Reset(timeout)
	}
	return c.writeTimer.C, nil
}

func (c *connection) waitWriteDone(timer <-chan time.Time) (err error) {
	if timer == nil {
		return <-c.writeTrigger
	}
	select {
	case err = <-c.writeTrigger:
		if !c.writeTimer.Stop() { // clean timer
			<-c.writeTimer.C
		}
		return err
	case <-timer:
		select {
		// try fetch writeTrigger if both cases fires
		case err = <-c.writeTrigger:
			return err
		default:
		}
		// if timeout, remove write event from poller
		// we cannot flush it again, since we don't if the poller is still process outputBuffer
		c.operator.Control(PollRW2R)
		return Exception(ErrWriteTimeout, c.remoteAddr.String())
	}
}

func (c *connection) getState() connState {
	return atomic.LoadInt32(&c.state)
}

func (c *connection) setState(newState connState) {
	atomic.StoreInt32(&c.state, newState)
}

func (c *connection) changeState(from, to connState) bool {
	return atomic.CompareAndSwapInt32(&c.state, from, to)
}
