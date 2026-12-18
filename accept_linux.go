//go:build linux

package netpoll

import "syscall"

var accept4Port = envInt(envAccept4Port, 0)

var delayedACKPort = envInt(envDelayedACKPort, 0)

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
