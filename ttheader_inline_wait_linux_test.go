//go:build linux && netpoll_local_diagnostics

package netpoll

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sort"
	"testing"
	"time"
)

// Measure a request on a second connection while a first request waits for a
// synchronous result. Run in a fresh process per mode, with one poller.
func TestTTHeaderInlineHandlerWait(t *testing.T) {
	if !diagEnabled || os.Getenv("NETPOLL_POLLER_NUM") != "1" {
		t.Skip("set NETPOLL_DIAG=1 and NETPOLL_POLLER_NUM=1")
	}
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	oldFramePort, oldWorkerPort := ttHeaderFramePort, connectionWorkerPort
	port := listener.Addr().(*net.TCPAddr).Port
	ttHeaderFramePort, connectionWorkerPort = port, port
	defer func() { ttHeaderFramePort, connectionWorkerPort = oldFramePort, oldWorkerPort }()

	const slowSequence = 1000
	slowStarted := make(chan struct{}, 1)
	handler := func(_ context.Context, conn Connection) error {
		reader := conn.Reader()
		frame, err := reader.Next(256)
		if err != nil {
			return err
		}
		seq := binary.BigEndian.Uint32(frame[8:])
		if err := reader.Release(); err != nil {
			return err
		}
		if seq >= slowSequence {
			slowStarted <- struct{}{}
			time.Sleep(4 * time.Millisecond)
		}
		var reply [4]byte
		binary.BigEndian.PutUint32(reply[:], seq)
		if _, err := conn.Writer().WriteBinary(reply[:]); err != nil {
			return err
		}
		return conn.Writer().Flush()
	}
	loop, err := NewEventLoop(handler)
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

	dial := func() net.Conn {
		t.Helper()
		conn, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
			conn.Close()
			t.Fatal(err)
		}
		return conn
	}
	send := func(conn net.Conn, seq uint32) {
		t.Helper()
		frame := testTCPFrame(seq)
		if n, err := conn.Write(frame); err != nil || n != len(frame) {
			t.Fatalf("write sequence %d, bytes %d: %v", seq, n, err)
		}
	}
	receive := func(conn net.Conn, seq uint32) {
		t.Helper()
		var reply [4]byte
		if _, err := io.ReadFull(conn, reply[:]); err != nil || binary.BigEndian.Uint32(reply[:]) != seq {
			t.Fatalf("reply %x for sequence %d: %v", reply, seq, err)
		}
	}

	slow, fast := dial(), dial()
	defer slow.Close()
	defer fast.Close()
	for _, conn := range []net.Conn{slow, fast} {
		send(conn, 0)
		receive(conn, 0)
	}
	const pairs = 24
	var latency [pairs]time.Duration
	before := frameDiagnostics.inlineComplete.Load()
	for i := range latency {
		seq := uint32(i + 1)
		send(slow, slowSequence+seq)
		select {
		case <-slowStarted:
		case <-time.After(time.Second):
			t.Fatal("first handler did not start")
		}
		start := time.Now()
		send(fast, seq)
		receive(fast, seq)
		latency[i] = time.Since(start)
		receive(slow, slowSequence+seq)
	}
	completedInline := frameDiagnostics.inlineComplete.Load() - before
	inlineCompleteEnabled := inlineCompleteSetting == "1"
	if inlineCompleteEnabled && completedInline != 2*pairs {
		t.Fatalf("expected %d requests on the inline path, got %d", 2*pairs, completedInline)
	}
	sort.Slice(latency[:], func(i, j int) bool { return latency[i] < latency[j] })
	t.Logf("inline=%t pairs=%d fast_p50=%v fast_p95=%v inline_requests=%d",
		inlineCompleteEnabled, pairs, latency[(pairs-1)/2], latency[(95*pairs+99)/100-1], completedInline)
}
