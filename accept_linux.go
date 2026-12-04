//go:build linux

package netpoll

import (
	"os"
	"strconv"
	"syscall"
)

var accept4Port, _ = strconv.Atoi(os.Getenv("NETPOLL_ACCEPT4_PORT"))

var delayedACKPort, _ = strconv.Atoi(os.Getenv("NETPOLL_DELAYED_ACK_PORT"))

// Let the kernel piggyback an ACK on the response when possible. This is
// a hint at accept time; subsequent ACK decisions remain with the TCP stack.
func preferDelayedACK(fd int) {
	_ = syscall.SetsockoptInt(fd, syscall.IPPROTO_TCP, syscall.TCP_QUICKACK, 0)
}

func acceptSocket(listener int, fast bool) (fd int, addr syscall.Sockaddr, nonblocking bool, err error) {
	if fast {
		fd, addr, err = syscall.Accept4(listener, syscall.SOCK_NONBLOCK)
		if err != syscall.ENOSYS && err != syscall.EINVAL {
			return fd, addr, err == nil, err
		}
	}
	fd, addr, err = syscall.Accept(listener)
	return fd, addr, false, err
}
