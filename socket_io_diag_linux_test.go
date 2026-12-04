//go:build linux

package netpoll

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func TestSocketReadPrefixCapacity(t *testing.T) {
	r := new(socketIORegistry)
	buf := make([]byte, 128)
	binary.BigEndian.PutUint32(buf, 96-4)
	binary.BigEndian.PutUint16(buf[4:], 0x1000)
	binary.BigEndian.PutUint16(buf[12:], 2)
	r.recordReadPrefix(buf, 11)
	r.recordReadPrefix(buf, 96)
	r.recordReadPrefix(buf[:64], 64)
	r.recordReadPrefix(buf[:64], 40)
	r.recordReadPrefix(buf, 40)
	if r.prefixes.complete.Load() != 1 || r.prefixes.full.Load() != 1 || r.prefixes.small.Load() != 1 ||
		r.prefixes.room.Load() != 1 || r.prefixes.other.Load() != 1 {
		t.Fatal("incorrect read-prefix classification")
	}
}

func TestSocketIOLoopback(t *testing.T) {
	const child = "NETPOLL_TEST_SOCKET_IO_CHILD"
	if os.Getenv(child) != "1" {
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		f, err := ln.File()
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSocketIOLoopback$")
		cmd.Env = append(os.Environ(), child+"=1", "NETPOLL_IO_DIAG_PORT="+strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))
		cmd.ExtraFiles = []*os.File{f}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("diagnostic process: %v\n%s", err, out)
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
	if !SocketIODiagnosticsEnabled() {
		t.Fatal("port gate disabled")
	}
	done := make(chan error, 2)
	el, err := NewEventLoop(func(_ context.Context, c Connection) error {
		b, err := c.Reader().Next(4)
		if err == nil && string(b) != "ping" {
			err = fmt.Errorf("wrong request: %q", b)
		}
		if err == nil {
			err = c.Reader().Release()
		}
		if err == nil {
			_, err = c.Writer().WriteBinary([]byte("pong"))
		}
		if err == nil {
			err = c.Writer().Flush()
		}
		done <- err
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- el.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := el.Shutdown(ctx); err != nil {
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
	client, err := net.DialTimeout("tcp4", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := client.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		var b [4]byte
		if _, err := io.ReadFull(client, b[:]); err != nil || string(b[:]) != "pong" {
			t.Fatalf("response: %q, %v", b, err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	var raw bytes.Buffer
	if err := WriteSocketIOSnapshot(&raw); err != nil {
		t.Fatal(err)
	}
	var snapshot struct {
		Registered  uint64         `json:"registered"`
		Total       socketIOValues `json:"total"`
		Connections []struct {
			ID uint64 `json:"id"`
			FD int    `json:"fd"`
			socketIOValues
		} `json:"connections"`
	}
	if err := json.Unmarshal(raw.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Registered != 1 || len(snapshot.Connections) != 1 {
		t.Fatalf("live rows: %s", raw.Bytes())
	}
	row := snapshot.Connections[0]
	if row.ID == 0 || row.Read["calls"] < 2 || row.Read["bytes"] != 8 || row.Write["calls"] != 2 || row.Write["bytes"] != 8 || row.Flush != 2 || snapshot.Total.Write["calls"] != row.Write["calls"] {
		t.Fatalf("wrong socket accounting: %s", raw.Bytes())
	}
	client.Close()
	deadline := time.Now().Add(2 * time.Second)
	for socketIOTrace.lookup(row.FD) != nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if socketIOTrace.lookup(row.FD) != nil {
		t.Fatal("closed fd still registered")
	}
	testSocketIORetry(t)
}

// Exercise the raw errno before netpoll normalizes EAGAIN, with a bounded
// nonblocking socket and no reader draining its send buffer.
func testSocketIORetry(t *testing.T) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fds[0])
	defer syscall.Close(fds[1])
	if err := syscall.SetsockoptInt(fds[0], syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
		t.Fatal(err)
	}
	if socketIOTrace.register(fds[0], &net.UnixAddr{Name: "unused", Net: "unix"}) != nil {
		t.Fatal("registered unrelated endpoint")
	}
	entry := socketIOTrace.register(fds[0], &net.TCPAddr{Port: socketIOTrace.port})
	defer socketIOTrace.live.Delete(fds[0])
	if entry.id <= 1 {
		t.Fatalf("reused connection identity: %d", entry.id)
	}
	bytesToSend := make([]byte, 1<<20)
	iov := make([]syscall.Iovec, 2)
	n, err := sendmsg(fds[0], [][]byte{bytesToSend[:256], bytesToSend[256:]}, iov, false)
	if err != nil || n <= 0 || n >= len(bytesToSend) {
		t.Fatalf("expected partial write, n=%d err=%v", n, err)
	}
	if _, err := sendmsg(fds[0], [][]byte{bytesToSend}, iov, false); err != syscall.EAGAIN {
		t.Fatalf("write errno: %v", err)
	}
	if _, err := readv(fds[0], [][]byte{bytesToSend[:1]}, iov); err != syscall.EAGAIN {
		t.Fatalf("read errno: %v", err)
	}
	val := entry.counts.snapshot()
	if val.Write["short_writes"] != 1 || val.Write["multi_iovec"] != 1 || val.Write["eagain"] != 1 || val.Read["eagain"] != 1 || val.Write["bytes"] != uint64(n) {
		t.Fatalf("partial IO counters: %+v", val)
	}
}
