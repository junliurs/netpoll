//go:build linux

package netpoll

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/cloudwego/netpoll/internal/runner"
)

func TestAdaptiveTTHeaderListenerSelection(t *testing.T) {
	tcp := &net.TCPAddr{Port: 32791}
	request := func(context.Context, Connection) error { return nil }
	ordinary := &options{onRequest: request}
	governed := &options{onRequest: request}
	WithAdaptiveTTHeader().f(governed)
	for _, test := range []struct {
		name string
		addr net.Addr
		opts *options
		port int
		want bool
	}{
		{"governed TCP", tcp, governed, useTTHeaderListener, true},
		{"ordinary server", tcp, ordinary, useTTHeaderListener, false},
		{"client", tcp, nil, useTTHeaderListener, false},
		{"no handler", tcp, &options{adaptiveTTHeader: true}, useTTHeaderListener, false},
		{"unix", &net.UnixAddr{Name: "svc", Net: "unix"}, governed, useTTHeaderListener, false},
		{"disabled", tcp, governed, 0, false},
		{"different port", tcp, governed, 8888, false},
		{"explicit port", tcp, ordinary, tcp.Port, true},
	} {
		if got := matchesTCPListener(test.addr, test.opts, test.port); got != test.want {
			t.Errorf("%s: got %t, want %t", test.name, got, test.want)
		}
	}
}

func TestTTHeaderFrameTCP(t *testing.T) {
	mode := os.Getenv("NETPOLL_TEST_FRAME_MODE")
	if mode == "" {
		for _, mode := range []string{"off", "gate", "deadline", "worker", "gate-worker", "reused-worker", "inline", "inline-skip", "handoff"} {
			t.Run(mode, func(t *testing.T) {
				l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
				if err != nil {
					t.Fatal(err)
				}
				defer l.Close()
				f, err := l.File()
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				port := l.Addr().(*net.TCPAddr).Port
				workerPort := 0
				if mode == "worker" || mode == "gate-worker" || mode == "reused-worker" || mode == "inline" || mode == "inline-skip" || mode == "handoff" {
					workerPort = port
				}
				if mode == "off" || mode == "worker" || mode == "reused-worker" {
					port = 0
				}
				minDispatches := "0"
				if mode == "reused-worker" {
					minDispatches = "9"
				}
				inline := "NETPOLL_INLINE_COMPLETE=0"
				if mode == "inline" || mode == "inline-skip" {
					inline = "NETPOLL_INLINE_COMPLETE=1"
				}
				readers := "0"
				if mode == "handoff" {
					readers = "2"
					// Protected admission takes precedence on the same listener,
					// including fragments resumed outside the epoll batch.
					inline = "NETPOLL_INLINE_COMPLETE=1"
				}
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTTHeaderFrameTCP$", "-test.v")
				cmd.Env = append(os.Environ(), "NETPOLL_TEST_FRAME_MODE="+mode, "NETPOLL_DIAG=1", inline, "NETPOLL_HANDOFF_READERS="+readers,
					"NETPOLL_FRAME_WANT_CACHE=1",
					"NETPOLL_CONN_WORKER_MIN_DISPATCHES="+minDispatches,
					"NETPOLL_TTHEADER_FRAME_PORT="+strconv.Itoa(port), "NETPOLL_CONN_WORKER_PORT="+strconv.Itoa(workerPort))
				cmd.ExtraFiles = []*os.File{f}
				out, err := cmd.CombinedOutput()
				t.Logf("%s", out)
				if err != nil {
					t.Fatal(err)
				}
			})
		}
		return
	}
	listenerFile := os.NewFile(3, "listener")
	listener, err := net.FileListener(listenerFile)
	listenerFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	failures := make(chan error, 4)
	onRead := func(_ context.Context, c Connection) error {
		r := c.Reader()
		p, err := r.Peek(14)
		if err == nil {
			size := int(binary.BigEndian.Uint32(p)) + 4
			if size != 256 || binary.BigEndian.Uint16(p[4:]) != 0x1000 {
				err = errors.New("unexpected test frame")
			} else {
				var data []byte
				data, err = r.Next(size)
				if err == nil {
					seq := binary.BigEndian.Uint32(data[8:])
					if !bytes.Equal(data, testTCPFrame(seq)) {
						err = errors.New("payload mismatch")
					}
					if err == nil {
						err = r.Release()
					}
					if err == nil {
						var response [4]byte
						binary.BigEndian.PutUint32(response[:], seq)
						_, err = c.Writer().WriteBinary(response[:])
					}
					if err == nil {
						err = c.Writer().Flush()
					}
				}
			}
		}
		if err != nil {
			failures <- err
			c.Close()
		}
		return err
	}
	var opts []Option
	if mode == "deadline" {
		opts = append(opts, WithReadTimeout(100*time.Millisecond))
	}
	if mode == "inline-skip" {
		SetInlineEligible(func(Connection) bool { return false })
	}
	loop, err := NewEventLoop(onRead, opts...)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- loop.Serve(listener) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := loop.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Error(ctx.Err())
		}
	}()
	client, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.SetDeadline(time.Now().Add(6 * time.Second))
	send := func(b []byte) {
		t.Helper()
		if n, err := client.Write(b); err != nil || n != len(b) {
			t.Fatalf("send %d: %v", n, err)
		}
	}
	receive := func(seq uint32) {
		t.Helper()
		var b [4]byte
		if _, err := io.ReadFull(client, b[:]); err != nil || binary.BigEndian.Uint32(b[:]) != seq {
			t.Fatalf("expected sequence %d, received %x, error %v", seq, b, err)
		}
	}
	split := func(seq uint32, prefix int, prior []byte) {
		t.Helper()
		frame := testTCPFrame(seq)
		blocks, deferred := diagWaitReadBlocks.Load(), frameDiagnostics.deferred.Load()
		send(append(prior, frame[:prefix]...))
		if len(prior) > 0 {
			receive(seq - 1)
		}
		end := time.Now().Add(time.Second)
		for diagWaitReadBlocks.Load() == blocks && frameDiagnostics.deferred.Load() == deferred {
			if time.Now().After(end) {
				t.Fatal("first fragment never reached the server")
			}
			runtime.Gosched()
		}
		send(frame[prefix:])
		receive(seq)
	}
	record := func(label string, before int64, prev map[string]uint64) map[string]uint64 {
		t.Helper()
		now := frameDiagnosticValues()
		for k, v := range prev {
			now[k] -= v
		}
		row, _ := json.Marshal(now)
		t.Logf("shape=%s wait_blocks=%d frames=%s", label, diagWaitReadBlocks.Load()-before, row)
		return now
	}
	const n = 32
	before, prev := diagWaitReadBlocks.Load(), frameDiagnosticValues()
	for i := uint32(0); i < n; i++ {
		send(testTCPFrame(i))
		receive(i)
		if mode == "reused-worker" && i < 8 && connWorkerDiagnostics.plans.Load() != 0 {
			t.Fatal("worker allocated before the ninth data dispatch")
		}
	}
	complete := record("complete", before, prev)
	if mode == "inline" && complete["inline_complete"] < n {
		t.Fatalf("inline complete %d < %d", complete["inline_complete"], n)
	}
	if mode == "inline-skip" && (complete["inline_complete"] != 0 || complete["inline_skipped"] < n || complete["worker_tasks"] < n) {
		t.Fatalf("inline eligibility skip mismatch: %+v", complete)
	}
	if mode == "handoff" && (complete["reader_handoff"] == 0 || complete["inline_complete"] != 0) {
		t.Fatalf("protected admission missing: %+v", complete)
	}
	before, prev = diagWaitReadBlocks.Load(), frameDiagnosticValues()
	for i := uint32(100); i < 100+n; i++ {
		split(i, 64, nil)
	}
	splitStats := record("split", before, prev)
	if mode == "inline" && splitStats["inline_complete"] < n {
		t.Fatalf("inline resumed complete %d < %d", splitStats["inline_complete"], n)
	}
	if mode == "gate" && frameDiagnostics.resumed.Load() <= prev["resumed_complete"] {
		t.Fatal("no frame completed before worker dispatch")
	}
	if mode == "deadline" && frameDiagnostics.timed.Load()-prev["deadline_bypass"] != n {
		t.Fatal("deadline bypass missing")
	}
	before, prev = diagWaitReadBlocks.Load(), frameDiagnosticValues()
	for i := uint32(200); i < 200+n; i += 4 {
		var batch []byte
		for j := uint32(0); j < 4; j++ {
			batch = append(batch, testTCPFrame(i+j)...)
		}
		send(batch)
		for j := uint32(0); j < 4; j++ {
			receive(i + j)
		}
	}
	record("coalesced_four", before, prev)
	before, prev = diagWaitReadBlocks.Load(), frameDiagnosticValues()
	for i := uint32(300); i < 300+n; i += 2 {
		split(i+1, 64, testTCPFrame(i))
	}
	record("complete_then_partial", before, prev)
	split(400, 3, nil)
	if mode == "gate" || mode == "handoff" {
		expired := frameDiagnostics.expired.Load()
		send(testTCPFrame(401)[:64])
		deadline := time.Now().Add(time.Second)
		for frameDiagnostics.expired.Load() == expired {
			if time.Now().After(deadline) {
				t.Fatal("stalled frame did not return to decoder")
			}
			time.Sleep(time.Millisecond)
		}
		send(testTCPFrame(401)[64:])
		receive(401)
	}
	send(testTCPFrame(500)[:64])
	if mode != "deadline" {
		client.(*net.TCPConn).CloseWrite()
	}
	select {
	case err := <-failures:
		if mode == "deadline" && !errors.Is(err, ErrReadTimeout) {
			t.Errorf("expected read timeout: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal(fmt.Errorf("missing terminal error in %s", mode))
	}
	if mode == "worker" || mode == "gate-worker" || mode == "reused-worker" {
		end := time.Now().Add(time.Second)
		for liveConnectionWorkers.Load() != 0 && time.Now().Before(end) {
			runtime.Gosched()
		}
		if liveConnectionWorkers.Load() != 0 || connWorkerDiagnostics.plans.Load() != 1 || connWorkerDiagnostics.submitted.Load() == 0 {
			t.Fatalf("connection worker lifecycle: %+v", frameDiagnosticValues())
		}
	}
}

func testTCPFrame(seq uint32) []byte {
	b := make([]byte, 256)
	binary.BigEndian.PutUint32(b, 252)
	binary.BigEndian.PutUint16(b[4:], 0x1000)
	binary.BigEndian.PutUint32(b[8:], seq)
	binary.BigEndian.PutUint16(b[12:], 1)
	for i := 18; i < len(b); i++ {
		b[i] = byte(seq + uint32(i))
	}
	return b
}

func TestReadFullIntoSegments(t *testing.T) {
	buf := NewLinkBuffer()
	defer buf.Close()
	var want []byte
	for i := 0; i < 4; i++ {
		segment := bytes.Repeat([]byte{byte(i + 'a')}, 4096)
		want = append(want, segment...)
		buf.WriteBinary(segment)
		if err := buf.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	c := &connection{inputBuffer: buf}
	borrowed, err := c.Next(19)
	if err != nil {
		t.Fatal(err)
	}
	copied := make([]byte, len(want)-20)
	if err := c.ReadFullInto(copied); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(borrowed, want[:19]) || !bytes.Equal(copied, want[19:len(want)-1]) || buf.Len() != 1 {
		t.Fatal("copy or previous borrow changed")
	}
	c.closeBy(poller)
	if err := c.ReadFullInto(make([]byte, 2)); !errors.Is(err, ErrEOF) || buf.Len() != 1 {
		t.Fatalf("short terminal read consumed bytes: %v, %d", err, buf.Len())
	}
	if err := c.ReadFullInto(copied[:1]); err != nil || copied[0] != want[len(want)-1] {
		t.Fatalf("last byte: %v", err)
	}
}

func TestConnectionWorkerPanic(t *testing.T) {
	report := make(chan interface{}, 1)
	runner.SetPanicHandler(func(_ context.Context, value interface{}) { report <- value })
	defer runner.SetPanicHandler(nil)
	c := &connection{onEvent: onEvent{ctx: context.Background()}, inputBuffer: NewLinkBuffer(), operator: new(FDOperator)}
	c.inputBuffer.WriteBinary([]byte("x"))
	c.inputBuffer.Flush()
	defer c.inputBuffer.Close()
	w := &connectionWorker{jobs: make(chan connectionWork, 1)}
	c.AddCloseCallback(func(Connection) error { close(w.jobs); return nil })
	if !c.lock(processing) {
		t.Fatal("connection already in use")
	}
	w.submit(c, connectionWork{request: func(context.Context, Connection) error { panic("test panic") }})
	select {
	case got := <-report:
		if got != "test panic" || c.IsActive() {
			t.Fatalf("panic callback: %v, active %v", got, c.IsActive())
		}
	case <-time.After(time.Second):
		t.Fatal("runner did not observe panic")
	}
}
