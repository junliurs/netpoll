//go:build !linux && !windows

package netpoll

import "syscall"

const accept4Port = 0

const delayedACKPort = 0

func preferDelayedACK(int) {}

func acceptSocket(listener int, _ bool) (int, syscall.Sockaddr, bool, error) {
	fd, addr, err := syscall.Accept(listener)
	return fd, addr, false, err
}
