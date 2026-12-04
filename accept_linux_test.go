package netpoll

import (
	"net"
	"syscall"
	"testing"
)

func TestAcceptNonblockingFlag(t *testing.T) {
	for _, on := range []bool{false, true} {
		l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		ln, err := ConvertListener(l)
		if err != nil {
			t.Fatal(err)
		}
		a := ln.(*listener)
		a.fastAccept = on
		if c, err := ln.Accept(); c != nil || err != nil {
			t.Fatalf("empty listener: %v %v", c, err)
		}
		cl, err := net.Dial("tcp4", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		c, err := ln.Accept()
		if err != nil || c == nil {
			t.Fatal(err)
		}
		fd := c.(*netFD)
		flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd.fd), syscall.F_GETFL, 0)
		if errno != 0 || (flags&syscall.O_NONBLOCK != 0) != on || fd.acceptedNonblock != on {
			t.Fatalf("flags %x accepted %v error %v", flags, fd.acceptedNonblock, errno)
		}
		c.Close()
		cl.Close()
		ln.Close()
	}
}

func TestAcceptedTCPQuickACKHint(t *testing.T) {
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	old := delayedACKPort
	delayedACKPort = l.Addr().(*net.TCPAddr).Port
	defer func() { delayedACKPort = old }()
	ln, err := ConvertListener(l)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if !ln.(*listener).preferDelayedACK {
		t.Fatal("listener port mismatch")
	}
	cl, err := net.Dial("tcp4", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c, err := ln.Accept()
	if err != nil || c == nil {
		t.Fatal(err)
	}
	defer c.Close()
	val, err := syscall.GetsockoptInt(c.(*netFD).fd, syscall.IPPROTO_TCP, syscall.TCP_QUICKACK)
	if err != nil || val != 0 {
		t.Fatalf("quickack=%d err=%v", val, err)
	}
}
