//go:build linux

package netpoll

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"
)

type completedResponse struct {
	id  byte
	err error
}

func openDeferredFlushPeer(t *testing.T, handler OnRequest, onClose func()) net.Conn {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	loop, err := NewEventLoop(handler, WithAdaptiveTTHeader(), WithWriteTimeout(100*time.Millisecond),
		WithOnPrepare(func(c Connection) context.Context {
			if err := syscall.SetsockoptInt(c.(Conn).Fd(), syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
				t.Error(err)
			}
			if onClose != nil {
				c.AddCloseCallback(func(Connection) error { onClose(); return nil })
			}
			return context.Background()
		}))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = loop.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := loop.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	peer, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	if err := peer.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return peer
}

func queueDeferredResponse(c Connection, id byte, size int, done func(error)) error {
	out, err := c.Writer().Malloc(size)
	if err != nil {
		return err
	}
	out[0] = id
	deferred, err := c.(*connection).FlushDeferred(done)
	if err == nil && !deferred {
		return errors.New("expected deferred flush")
	}
	return err
}

func awaitDeferredFlush[T any](t *testing.T, results <-chan T) T {
	t.Helper()
	select {
	case result := <-results:
		return result
	case <-time.After(time.Second):
		t.Fatal("missing deferred flush result")
		var zero T
		return zero
	}
}

func TestDeferredFlushReportsEachResponse(t *testing.T) {
	results := make(chan completedResponse, 2)
	peer := openDeferredFlushPeer(t, func(_ context.Context, c Connection) error {
		if _, err := c.Reader().ReadByte(); err != nil {
			return err
		}
		c.Reader().Release()
		if err := queueDeferredResponse(c, 1, 1, func(err error) {
			results <- completedResponse{1, err}
		}); err != nil {
			return err
		}
		return queueDeferredResponse(c, 2, 1<<20, func(err error) {
			results <- completedResponse{2, err}
		})
	}, nil)
	if _, err := peer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	var response [1]byte
	if _, err := io.ReadFull(peer, response[:]); err != nil || response[0] != 1 {
		t.Fatalf("first response %v, error %v", response, err)
	}
	first, second := awaitDeferredFlush(t, results), awaitDeferredFlush(t, results)
	if first.id != 1 || first.err != nil || second.id != 2 || !errors.Is(second.err, ErrWriteTimeout) {
		t.Fatalf("first response %d: %v, second response %d: %v", first.id, first.err, second.id, second.err)
	}
}

func TestCloseCompletesDeferredFlush(t *testing.T) {
	results := make(chan error, 2)
	queued := make(chan *connection, 1)
	releaseRequest := make(chan struct{})
	disconnected := make(chan struct{}, 1)
	peer := openDeferredFlushPeer(t, func(_ context.Context, c Connection) error {
		if _, err := c.Reader().ReadByte(); err != nil {
			return err
		}
		c.Reader().Release()
		if err := queueDeferredResponse(c, 1, 1<<20, func(err error) { results <- err }); err != nil {
			return err
		}
		queued <- c.(*connection)
		<-releaseRequest
		return nil
	}, func() { disconnected <- struct{}{} })
	defer close(releaseRequest)
	if _, err := peer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	c := awaitDeferredFlush(t, queued)
	disconnectErr := make(chan error, 1)
	go func() { disconnectErr <- c.Close() }()
	deadline := time.Now().Add(time.Second)
	// Release OnRequest while Close has either marked it closed or started
	// handling the pending bytes. Close may run on a different goroutine.
	for c.IsActive() && c.isUnlock(flushing) && time.Now().Before(deadline) {
		time.Sleep(time.Microsecond)
	}
	releaseRequest <- struct{}{}
	if err := awaitDeferredFlush(t, disconnectErr); err != nil {
		t.Fatal(err)
	}
	if err := awaitDeferredFlush(t, results); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("completion returned %v, want %v", err, ErrConnClosed)
	}
	awaitDeferredFlush(t, disconnected)
	select {
	case err := <-results:
		t.Fatalf("duplicate completion with %v", err)
	default:
	}
}

func TestDeferredFlushContinuesAfterCallbackPanic(t *testing.T) {
	results := make(chan error, 1)
	peer := openDeferredFlushPeer(t, func(_ context.Context, c Connection) error {
		if _, err := c.Reader().ReadByte(); err != nil {
			return err
		}
		c.Reader().Release()
		if err := queueDeferredResponse(c, 1, 1, func(error) { panic("failed completion") }); err != nil {
			return err
		}
		return queueDeferredResponse(c, 2, 1, func(err error) { results <- err })
	}, nil)
	if _, err := peer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	var response [2]byte
	if _, err := io.ReadFull(peer, response[:]); err != nil || response != [2]byte{1, 2} {
		t.Fatalf("responses %v, error %v", response, err)
	}
	if err := awaitDeferredFlush(t, results); err != nil {
		t.Fatal(err)
	}
}
