//go:build linux

package netpoll

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

// A short write on the guarded reader must not block the epoll callback. The
// deferred flush hands the write to the worker continuation and reports the
// real result there.
func TestLightFrameDeferredWrite(t *testing.T) {
	if os.Getenv("NETPOLL_TEST_LIGHT_DEFERRED") != "1" {
		// Pollers outlive a listener. Configure diagnostics before the child
		// starts any pollers instead of changing process-wide state at runtime.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLightFrameDeferredWrite$", "-test.v")
		cmd.Env = append(os.Environ(), "NETPOLL_TEST_LIGHT_DEFERRED=1", "NETPOLL_DIAG=1", "NETPOLL_POLLER_NUM=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("light-frame test: %v\n%s", err, out)
		}
		return
	}
	SetLightFrameHandoff("Test", 8<<10)

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	const slowSequence = 1000
	frameSize := len(testLightMethodFrame(slowSequence, "Test"))
	writeResult := make(chan error, 1)
	loop, err := NewEventLoop(func(_ context.Context, c Connection) error {
		frame, err := c.Reader().Next(frameSize)
		if err != nil {
			return err
		}
		seq := binary.BigEndian.Uint32(frame[8:])
		if err := c.Reader().Release(); err != nil {
			return err
		}
		if seq != slowSequence {
			if err := c.Writer().WriteByte(1); err != nil {
				return err
			}
			return c.Writer().Flush()
		}
		if _, err := c.Writer().Malloc(1 << 20); err != nil {
			return err
		}
		deferred, err := c.(*connection).FlushDeferred(func(err error) {
			writeResult <- err
		})
		if err != nil {
			writeResult <- err
			return err
		}
		if !deferred {
			writeResult <- errors.New("adaptive connection did not defer the flush")
		}
		return nil
	}, WithAdaptiveTTHeader(), WithWriteTimeout(120*time.Millisecond), WithOnPrepare(func(c Connection) context.Context {
		if err := syscall.SetsockoptInt(c.(Conn).Fd(), syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
			t.Error(err)
		}
		return context.Background()
	}))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = loop.Serve(listener) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = loop.Shutdown(ctx)
	}()

	peer, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}

	reply := make([]byte, 1)
	for seq := uint32(1); seq <= 16; seq++ {
		if _, err := peer.Write(testLightMethodFrame(seq, "Test")); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(peer, reply); err != nil {
			t.Fatal(err)
		}
	}
	if frameDiagnostics.lightDirect.Load() == 0 {
		t.Fatal("warmup did not exercise the guarded reader")
	}

	direct := frameDiagnostics.lightDirect.Load()
	takeovers := frameDiagnostics.lightTakeovers.Load()
	waits := frameDiagnostics.inlineWriteWait.Load()
	if _, err := peer.Write(testLightMethodFrame(slowSequence, "Test")); err != nil {
		t.Fatal(err)
	}
	var got error
	select {
	case got = <-writeResult:
	case <-time.After(time.Second):
		t.Fatal("write result missing")
	}
	if !errors.Is(got, ErrWriteTimeout) {
		t.Fatalf("write result %v, want %v", got, ErrWriteTimeout)
	}
	if delta := frameDiagnostics.lightDirect.Load() - direct; delta != 1 {
		t.Fatalf("direct callbacks %d, want 1", delta)
	}
	if delta := frameDiagnostics.lightTakeovers.Load() - takeovers; delta != 0 {
		t.Fatalf("reader takeovers %d, want 0", delta)
	}
	if delta := frameDiagnostics.inlineWriteWait.Load() - waits; delta != 1 {
		t.Fatalf("write continuations %d, want 1", delta)
	}
}
