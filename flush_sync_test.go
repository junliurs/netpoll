//go:build !windows

package netpoll

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"
)

// Under adaptive admission Flush defers the send to the batch epilogue and
// reports success before the write result is known. FlushSync and FlushDeferred
// must report the real short-write error to a governed caller.
func TestFlushSyncReportsShortWriteError(t *testing.T) {
	for _, mode := range []string{"flush", "sync", "deferred"} {
		t.Run(mode, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()

			results := make(chan error, 1)
			disconnected := make(chan struct{}, 1)
			opts := []Option{
				WithWriteTimeout(40 * time.Millisecond),
				WithOnPrepare(func(c Connection) context.Context {
					if err := syscall.SetsockoptInt(c.(Conn).Fd(), syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
						results <- err
					}
					c.AddCloseCallback(func(Connection) error {
						disconnected <- struct{}{}
						return nil
					})
					return context.Background()
				}),
				WithAdaptiveTTHeader(),
			}
			loop, err := NewEventLoop(func(_ context.Context, c Connection) error {
				if err := c.Reader().Skip(32); err != nil {
					results <- err
					return err
				}
				c.Reader().Release()
				if _, err := c.Writer().Malloc(1 << 20); err != nil {
					results <- err
					return err
				}
				switch mode {
				case "sync":
					flushErr := c.(*connection).FlushSync()
					results <- flushErr
					return flushErr
				case "deferred":
					deferred, flushErr := c.(*connection).FlushDeferred(func(err error) {
						results <- err
					})
					if flushErr != nil {
						results <- flushErr
						return flushErr
					}
					if !deferred {
						t.Error("adaptive connection did not defer the flush")
					}
					return nil
				default:
					flushErr := c.Writer().Flush()
					results <- flushErr
					return flushErr
				}
			}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = loop.Serve(listener) }()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = loop.Shutdown(ctx)
			}()

			peer, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if err := peer.(*net.TCPConn).SetReadBuffer(4096); err != nil {
				t.Fatal(err)
			}
			if _, err := peer.Write(make([]byte, 32)); err != nil {
				t.Fatal(err)
			}

			select {
			case got := <-results:
				switch mode {
				case "flush":
					if got != nil {
						t.Fatalf("Flush returned %v, want the deferred success", got)
					}
					select {
					case <-disconnected:
					case <-time.After(time.Second):
						t.Fatal("missing close from the deferred write")
					}
				default:
					if got == nil {
						t.Fatalf("%s reported success for a stalled response", mode)
					}
				}
			case <-time.After(time.Second):
				t.Fatal("callback did not return")
			}
		})
	}
}
