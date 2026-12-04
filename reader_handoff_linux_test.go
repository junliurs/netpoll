package netpoll

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/netpoll/internal/runner"
)

// Two connections occupy the former readers. A third has to get a reply on
// the only epoll instance before either blocked handler is allowed to return.
func TestReaderHandoffKeepsPolling(t *testing.T) {
	testHandoffConnections(t, false, 2)
}

func TestLightFrameHandoff(t *testing.T) {
	testHandoffConnections(t, true, 2)
}

func TestLightFrameWorker(t *testing.T) {
	testHandoffConnections(t, true, 0)
}

func testHandoffConnections(t *testing.T, light bool, readers int) {
	t.Helper()
	if os.Getenv("NETPOLL_TEST_HANDOFF") != "1" {
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		file, err := ln.File()
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.v")
		port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
		cmd.ExtraFiles = []*os.File{file}
		cmd.Env = append(os.Environ(), "NETPOLL_TEST_HANDOFF=1", "NETPOLL_POLLER_NUM=1", "NETPOLL_HANDOFF_READERS="+strconv.Itoa(readers), "NETPOLL_DIAG=1", "NETPOLL_BATCH_FLUSH=1", "NETPOLL_TTHEADER_FRAME_PORT="+port, "NETPOLL_CONN_WORKER_PORT="+port)
		if light {
			cmd.Env = append(cmd.Env, "NETPOLL_INLINE_COMPLETE=1")
		}
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v\n%s", err, output)
		}
		return
	}
	f := os.NewFile(3, "listener")
	ln, err := net.FileListener(f)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var delayNextWait atomic.Bool
	queued, resume, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	if light {
		SetLightFrameHandoff("GetImpr", 8<<10)
		SetInlineEligible(func(Connection) bool { return true })
		submit := runner.RunTask
		runner.RunTask = func(ctx context.Context, f func()) {
			if delayNextWait.CompareAndSwap(true, false) {
				submit(ctx, func() {
					close(queued)
					<-resume
					f()
					close(finished)
				})
				return
			}
			submit(ctx, f)
		}
	}
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	entered := make(chan uint32, 2)
	extraRead := make(chan struct{})
	writing := make(chan struct{})
	pipelined := make(chan struct{})
	loop, err := NewEventLoop(func(_ context.Context, c Connection) error {
		r := c.Reader()
		b, err := r.Next(256)
		if err != nil {
			return err
		}
		id := binary.BigEndian.Uint32(b[8:])
		if err = r.Release(); err != nil {
			return err
		}
		if id == 1 || id == 2 {
			entered <- id
			<-release
		}
		// The synchronous client response on another descriptor belongs to
		// the same single epoll instance as this validated light frame.
		if id == 42 {
			downstream, err := NewDialer().DialConnection("tcp4", ln.Addr().String(), time.Second)
			if err != nil {
				return err
			}
			defer downstream.Close()
			downstream.SetReadTimeout(time.Second)
			if _, err = downstream.Write(testLightMethodFrame(43, "GetImpr")); err != nil {
				return err
			}
			b, err := downstream.Reader().Next(4)
			if err != nil || binary.BigEndian.Uint32(b) != 43 {
				return io.ErrUnexpectedEOF
			}
		}
		if id == 10 {
			close(extraRead)
			next, err := r.Next(256)
			if err != nil {
				return err
			}
			if binary.BigEndian.Uint32(next[8:]) != 11 {
				return io.ErrUnexpectedEOF
			}
			if err = r.Release(); err != nil {
				return err
			}
		}
		if id == 22 {
			close(pipelined)
		}
		if id == 20 || id == 30 {
			if id == 30 {
				c.SetWriteTimeout(300 * time.Millisecond)
				delayNextWait.Store(true)
			}
			body := make([]byte, 8<<20)
			body[len(body)-1] = 42
			if _, err := c.Writer().WriteBinary(body); err != nil {
				return err
			}
			if id == 20 {
				close(writing)
			}
			return c.Writer().Flush()
		}
		var reply [4]byte
		binary.BigEndian.PutUint32(reply[:], id)
		if _, err = c.Writer().WriteBinary(reply[:]); err != nil {
			return err
		}
		return c.Writer().Flush()
	})
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- loop.Serve(ln) }()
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
	connections := make([]net.Conn, 3)
	for i := range connections {
		c, err := net.DialTimeout("tcp4", ln.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		connections[i] = c
		defer c.Close()
		if err := c.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	defer unblock()
	send := func(i int, id uint32) {
		t.Helper()
		frame := testTCPFrame(id)
		if light {
			method := "AddImpr"
			if id == 42 || id == 4 || id == 20 || id == 21 || id == 30 {
				method = "GetImpr"
			}
			frame = testLightMethodFrame(id, method)
		}
		if n, err := connections[i].Write(frame); err != nil || n != 256 {
			t.Fatalf("request %d: %d %v", id, n, err)
		}
	}
	receive := func(i int, id uint32) {
		t.Helper()
		var buf [4]byte
		if _, err := io.ReadFull(connections[i], buf[:]); err != nil || binary.BigEndian.Uint32(buf[:]) != id {
			t.Fatalf("reply %d: %x %v", id, buf, err)
		}
	}
	// Warm all connections and allow both standbys to enter their receive.
	for i := range connections {
		send(i, 0)
		receive(i, 0)
	}
	before := frameDiagnostics.readerHandoff.Load()
	workers := connWorkerDiagnostics.submitted.Load()
	for i := 0; i < 2; i++ {
		want := uint32(i + 1)
		send(i, want)
		select {
		case got := <-entered:
			if got != want {
				t.Fatalf("handler %d, want %d", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("missing blocked handler")
		}
	}
	busy := frameDiagnostics.readerBusy.Load()
	send(2, 3)
	receive(2, 3)
	if readers == 0 {
		if frameDiagnostics.readerHandoff.Load() != before || connWorkerDiagnostics.submitted.Load()-workers < 3 {
			t.Fatalf("expected worker-only heavy calls: %+v", frameDiagnosticValues())
		}
	} else if frameDiagnostics.readerHandoff.Load()-before != 2 || frameDiagnostics.readerBusy.Load() == busy {
		t.Fatalf("expected two occupied standbys and a worker fallback: %+v", frameDiagnosticValues())
	}
	if light {
		// On the same connection, AddImpr fell back while both standbys were
		// busy. The following GetImpr can still complete directly.
		direct := frameDiagnostics.inlineComplete.Load()
		send(2, 4)
		receive(2, 4)
		if frameDiagnostics.inlineComplete.Load() != direct+1 {
			t.Fatal("light method did not run directly")
		}
	}
	if light {
		send(2, 42)
		receive(2, 42)
	}
	unblock()
	receive(0, 1)
	receive(1, 2)
	// A protocol callback may read more bytes even after a full TTHeader frame.
	send(0, 10)
	select {
	case <-extraRead:
	case <-time.After(time.Second):
		t.Fatal("handler did not start its second read")
	}
	send(0, 11)
	receive(0, 10)

	// Keep one client from reading a response larger than the socket buffer.
	// The same epoll must finish a different request and later drain this write.
	send(0, 20)
	select {
	case <-writing:
	case <-time.After(time.Second):
		t.Fatal("large response did not start")
	}
	send(1, 21)
	receive(1, 21)
	// The following call has arrived on the backpressured connection.
	// Its handler must not touch the prior response's output buffer.
	send(0, 22)
	select {
	case <-pipelined:
		t.Fatal("next callback started while the previous write was blocked")
	case <-time.After(30 * time.Millisecond):
	}
	if n, err := io.CopyN(io.Discard, connections[0], (8<<20)-1); err != nil || n != (8<<20)-1 {
		t.Fatalf("large response: %d %v", n, err)
	}
	var last [1]byte
	if _, err := io.ReadFull(connections[0], last[:]); err != nil || last[0] != 42 {
		t.Fatalf("large response tail: %x %v", last, err)
	}
	receive(0, 22)
	if light && frameDiagnostics.inlineWriteWait.Load() == 0 {
		t.Fatal("large inline response did not hand off its write wait")
	}
	if light {
		send(0, 30)
		select {
		case <-queued:
		case <-time.After(time.Second):
			t.Fatal("no write continuation")
		}
		time.Sleep(350 * time.Millisecond)
		send(1, 21)
		receive(1, 21)
		close(resume)
		select {
		case <-finished:
		case <-time.After(150 * time.Millisecond):
			t.Fatal("write timeout started over when the worker resumed")
		}
	}
}

func testLightMethodFrame(seq uint32, method string) []byte {
	b := make([]byte, 256)
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	binary.BigEndian.PutUint16(b[4:], 0x1000)
	binary.BigEndian.PutUint32(b[8:], seq)
	binary.BigEndian.PutUint16(b[12:], 4)
	// A single IntKeyValue with ToMethod=GetImpr, even on AddImpr calls.
	copy(b[16:], []byte{0x10, 0, 1, 0, 9, 0, 7})
	copy(b[23:], "GetImpr")
	w := b[30:]
	binary.BigEndian.PutUint32(w, uint32(len(w)-4))
	binary.BigEndian.PutUint32(w[4:], 0x80010001)
	binary.BigEndian.PutUint32(w[8:], uint32(len(method)))
	copy(w[12:], method)
	binary.BigEndian.PutUint32(w[12+len(method):], seq)
	return b
}
