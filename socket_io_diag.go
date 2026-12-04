//go:build !windows

package netpoll

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var socketIOTrace = newSocketIOTrace(os.Getenv("NETPOLL_IO_DIAG_PORT"))

type ioCounters struct {
	read, write                               ioDirection
	flushCalls, flushWithInput, writableCalls atomic.Uint64
}

type ioDirection struct {
	calls, bytes, iovecs, multiIovec, shortWrites, again, interrupted, errors, zero atomic.Uint64
	scalar                                                                          atomic.Uint64
}

type socketIOEntry struct {
	fd     int
	id     uint64
	counts ioCounters
}

type socketIORegistry struct {
	port     int
	sequence atomic.Uint64
	live     sync.Map   // fd -> *socketIOEntry, removed before closing the socket
	total    ioCounters // includes connections that have already closed
	prefixes struct {
		complete, full, small, room, other atomic.Uint64
	}
}

// Count single-vector reads that start with a plausible TTHeader prefix.
// "full" means the kernel filled the offered slice. It gives no information
// about how many more bytes were queued. Never inspect unreturned bytes.
func (r *socketIORegistry) recordReadPrefix(buf []byte, n int) {
	if n < 14 || binary.BigEndian.Uint16(buf[4:]) != 0x1000 {
		r.prefixes.other.Add(1)
		return
	}
	size := uint64(binary.BigEndian.Uint32(buf)) + 4
	header := uint64(binary.BigEndian.Uint16(buf[12:])) * 4
	if header == 0 || header+14 > size {
		r.prefixes.other.Add(1)
		return
	}
	switch {
	case uint64(n) >= size:
		r.prefixes.complete.Add(1)
	case n == len(buf):
		r.prefixes.full.Add(1)
	case uint64(len(buf)) < size:
		r.prefixes.small.Add(1)
	default:
		r.prefixes.room.Add(1)
	}
}

func newSocketIOTrace(value string) *socketIORegistry {
	port, err := strconv.Atoi(value)
	if runtime.GOOS != "linux" || err != nil || port <= 0 || port > 65535 {
		return nil
	}
	return &socketIORegistry{port: port}
}

// SocketIODiagnosticsEnabled reports whether counters for the selected TCP
// listener were requested at startup. Diagnostics collect no wire content.
func SocketIODiagnosticsEnabled() bool { return socketIOTrace != nil }

func (r *socketIORegistry) register(fd int, addr net.Addr) *socketIOEntry {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok || tcp == nil || tcp.Port != r.port {
		return nil
	}
	entry := &socketIOEntry{id: r.sequence.Add(1), fd: fd}
	r.live.Store(fd, entry)
	return entry
}

func (r *socketIORegistry) lookup(fd int) *socketIOEntry {
	ptr, _ := r.live.Load(fd)
	entry, _ := ptr.(*socketIOEntry)
	return entry
}

func (r *socketIORegistry) recordFlush(fd int, input *LinkBuffer) {
	if entry := r.lookup(fd); entry != nil {
		entry.counts.flushCalls.Add(1)
		r.total.flushCalls.Add(1)
		if input != nil && input.Len() > 0 {
			entry.counts.flushWithInput.Add(1)
			r.total.flushWithInput.Add(1)
		}
	}
}

func (r *socketIORegistry) recordWritable(fd int) {
	if entry := r.lookup(fd); entry != nil {
		entry.counts.writableCalls.Add(1)
		r.total.writableCalls.Add(1)
	}
}

func (c *ioDirection) record(n int, err syscall.Errno, vectors int, short bool) {
	c.calls.Add(1)
	c.iovecs.Add(uint64(vectors))
	if vectors > 1 {
		c.multiIovec.Add(1)
	}
	switch err {
	case 0:
		if n > 0 {
			c.bytes.Add(uint64(n))
		} else {
			c.zero.Add(1)
		}
		if short {
			c.shortWrites.Add(1)
		}
	case syscall.EAGAIN:
		c.again.Add(1)
	case syscall.EINTR:
		c.interrupted.Add(1)
	default:
		c.errors.Add(1)
	}
}

func (r *socketIORegistry) recordWrite(entry *socketIOEntry, n int, err syscall.Errno, iov []syscall.Iovec) {
	var offered uint64
	for i := range iov {
		offered += uint64(iov[i].Len)
	}
	short := err == 0 && n > 0 && uint64(n) < offered
	entry.counts.write.record(n, err, len(iov), short)
	r.total.write.record(n, err, len(iov), short)
}

func (d *ioDirection) snapshot() map[string]uint64 {
	return map[string]uint64{"calls": d.calls.Load(), "scalar_calls": d.scalar.Load(), "bytes": d.bytes.Load(), "iovecs": d.iovecs.Load(),
		"multi_iovec": d.multiIovec.Load(), "short_writes": d.shortWrites.Load(), "eagain": d.again.Load(),
		"eintr": d.interrupted.Load(), "other_errors": d.errors.Load(), "zero": d.zero.Load()}
}

type socketIOValues struct {
	Read                   map[string]uint64 `json:"read"`
	Write                  map[string]uint64 `json:"write"`
	Flush                  uint64            `json:"flush"`
	FlushWithBufferedInput uint64            `json:"flush_with_buffered_input"`
	Writable               uint64            `json:"writable_calls"`
}

func (c *ioCounters) snapshot() socketIOValues {
	return socketIOValues{Read: c.read.snapshot(), Write: c.write.snapshot(), Flush: c.flushCalls.Load(),
		FlushWithBufferedInput: c.flushWithInput.Load(), Writable: c.writableCalls.Load()}
}

// WriteSocketIOSnapshot reads cumulative counters. IDs identify connection
// lifetimes across snapshots even if the OS reuses an fd. Counters are read
// independently while traffic proceeds; compare deltas over a diagnostic window.
func WriteSocketIOSnapshot(w io.Writer) error {
	r := socketIOTrace
	if r == nil {
		return nil
	}
	type row struct {
		ID uint64 `json:"id"`
		FD int    `json:"fd"`
		socketIOValues
	}
	var rows []row
	r.live.Range(func(_, value any) bool {
		e := value.(*socketIOEntry)
		rows = append(rows, row{e.id, e.fd, e.counts.snapshot()})
		return true
	})
	sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	return json.NewEncoder(w).Encode(struct {
		PID          int               `json:"pid"`
		Port         int               `json:"port"`
		TimeNS       int64             `json:"time_ns"`
		Registered   uint64            `json:"registered"`
		Scheduling   string            `json:"scheduling,omitempty"`
		Frames       map[string]uint64 `json:"frames,omitempty"`
		ReadPrefixes map[string]uint64 `json:"single_read_prefixes"`
		Total        socketIOValues    `json:"total"`
		Connections  []row             `json:"connections"`
	}{os.Getpid(), r.port, time.Now().UnixNano(), r.sequence.Load(), DiagReport(), frameDiagnosticValues(),
		map[string]uint64{"complete": r.prefixes.complete.Load(), "partial_filled_buffer": r.prefixes.full.Load(),
			"partial_small_buffer_with_room": r.prefixes.small.Load(), "partial_frame_fits_buffer": r.prefixes.room.Load(),
			"unclassified": r.prefixes.other.Load()}, r.total.snapshot(), rows})
}
